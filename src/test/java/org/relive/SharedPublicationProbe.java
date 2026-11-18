package org.relive;

import java.io.IOException;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import software.amazon.awssdk.services.s3.model.S3Exception;

/** Explicit cloud check of the staging exclusion used by writeLevelOne, not COS compare-and-set. */
public final class SharedPublicationProbe {
    private static void require(boolean condition, String message) throws IOException {
        if (!condition) throw new IOException(message);
    }

    private static String hash(byte[] bytes) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
    }

    private static Layout.Run stage(Path path, String value) throws IOException {
        var rows = List.of(new SortedRun.Row("01", 10, value)).iterator();
        return SortedRun.write(path, () -> rows.hasNext() ? rows.next() : null, 1, 1);
    }

    private static void await(Path file) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (!Files.exists(file)) {
            require(System.nanoTime() < deadline, "Timed out waiting for " + file.getFileName());
            Thread.sleep(20);
        }
    }

    private static void worker(String[] args) throws Exception {
        var config = StorageConfig.load(Path.of(args[1]));
        Path output = Path.of(args[2]), staging = config.cfsDirectory().resolve(args[3]);
        String id = args[4];
        var result = new LinkedHashMap<String, Object>();
        result.put("pid", ProcessHandle.current().pid());
        result.put("value", id.equals("0") ? "aa" : "bb");
        try {
            await(output.resolve("start"));
            Layout.Run descriptor;
            try {
                descriptor = stage(staging, (String) result.get("value"));
            } catch (FileAlreadyExistsException excluded) {
                result.put("status", "excluded_before_upload");
                Files.writeString(output.resolve("ready-" + id), "excluded", StandardOpenOption.CREATE_NEW);
                return;
            }
            result.put("staged_sha256", hash(Files.readAllBytes(staging)));
            result.put("bytes", descriptor.bytes());
            Files.writeString(output.resolve("ready-" + id), "reserved", StandardOpenOption.CREATE_NEW);
            await(output.resolve("release"));
            try (var objects = new ObjectStorage(config)) {
                objects.upload(descriptor.name(), staging);
            }
            Files.delete(staging);
            TestStores.forceDirectory(staging.getParent());
            result.put("status", "uploaded_and_staging_released");
        } catch (Throwable error) {
            result.put("status", "failed");
            result.put("error", error.toString());
            throw error;
        } finally {
            Files.writeString(output.resolve("worker-" + id + ".json"), Protocol.JSON.toJson(result) + "\n",
                    StandardOpenOption.CREATE_NEW);
        }
    }

    public static void main(String[] args) throws Exception {
        if (args.length == 5 && args[0].equals("worker")) { worker(args); return; }
        if (args.length != 2) throw new IllegalArgumentException("Expected CONFIG FRESH_CFS_REPORT_DIRECTORY");
        var config = StorageConfig.load(Path.of(args[0]));
        Path output = Path.of(args[1]);
        StorageConfig.validateMount(output.getParent().toRealPath(), Files.readString(Path.of("/proc/self/mountinfo")));
        Files.createDirectory(output);
        Files.createDirectory(config.cfsDirectory());
        String name = UUID.randomUUID() + ".sst";
        var report = new LinkedHashMap<String, Object>();
        report.put("started_utc", Instant.now().toString());
        report.put("scope", "Two processes, one host/NFS client, real CFS staging and COS; no crash or cross-host proof");
        report.put("config_sha256", hash(Files.readAllBytes(Path.of(args[0]))));
        report.put("location", config.identity());
        report.put("object", config.objectPrefix() + "/" + name);
        report.put("budget", "90 seconds; two 128 MiB workers; less than 1 MiB data; stop on first unexpected result");
        var processes = new ArrayList<Process>();
        long started = System.nanoTime();
        Throwable failure = null;
        try {
            for (int i = 0; i < 2; i++) {
                var command = List.of(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                        "-Xmx128m", "-cp", System.getProperty("java.class.path"), SharedPublicationProbe.class.getName(),
                        "worker", Path.of(args[0]).toAbsolutePath().toString(), output.toAbsolutePath().toString(), name, "" + i);
                processes.add(new ProcessBuilder(command).redirectErrorStream(true)
                        .redirectOutput(output.resolve("worker-" + i + ".log").toFile()).start());
            }
            Files.writeString(output.resolve("start"), "start", StandardOpenOption.CREATE_NEW);
            await(output.resolve("ready-0")); await(output.resolve("ready-1"));
            var reservations = List.of(Files.readString(output.resolve("ready-0")), Files.readString(output.resolve("ready-1")));
            report.put("reservations", reservations);
            require(reservations.contains("reserved") && reservations.contains("excluded"), "CFS did not exclude a second publisher");
            Files.writeString(output.resolve("release"), "release", StandardOpenOption.CREATE_NEW);
            for (var process : processes) {
                require(process.waitFor(25, TimeUnit.SECONDS), "Worker exceeded publication deadline");
                require(process.exitValue() == 0, "Worker failed; see its log");
            }
            int winner = reservations.indexOf("reserved");
            var saved = Protocol.JSON.fromJson(Files.readString(output.resolve("worker-" + winner + ".json")),
                    com.google.gson.JsonObject.class);
            long length = saved.get("bytes").getAsLong();
            String expected = saved.get("staged_sha256").getAsString();
            try (var objects = new ObjectStorage(config); var input = objects.open(name, length)) {
                require(expected.equals(hash(input.read(Math.toIntExact(length), 0).array())), "Published bytes differ from CFS winner");
            }
            report.put("winner_sha256", expected); report.put("object_bytes", length);
            Path staging = config.cfsDirectory().resolve(name);
            require(!Files.exists(staging), "Successful staging was not released");
            stage(staging, "cc");
            try (var objects = new ObjectStorage(config)) {
                try { objects.upload(name, staging); throw new AssertionError("Existing COS object was overwritten"); }
                catch (IOException rejected) {
                    require(rejected.getCause() instanceof S3Exception status
                            && (status.statusCode() == 409 || status.statusCode() == 412), "Unexpected upload failure: " + rejected);
                    report.put("sequential_collision_status", ((S3Exception) rejected.getCause()).statusCode());
                }
            }
            require(Files.exists(staging), "Failed upload lost its staging file");
            try (var observer = new ObjectStorage(config); var input = observer.open(name, length)) {
                require(expected.equals(hash(input.read(Math.toIntExact(length), 0).array())), "Rejected upload changed published bytes");
            }
            report.put("status", "passed");
            report.put("retained", "One COS winner and rejected CFS staging retained with this acceptance record");
        } catch (Throwable error) {
            failure = error; report.put("status", "failed"); report.put("first_failure", error.toString());
        } finally {
            for (var process : processes) if (process.isAlive()) {
                process.destroy(); if (!process.waitFor(5, TimeUnit.SECONDS)) process.destroyForcibly();
            }
            report.put("finished_utc", Instant.now().toString());
            report.put("wall_seconds", (System.nanoTime() - started) / 1e9);
            Files.writeString(output.resolve("report.json"), Protocol.JSON.toJson(report) + "\n", StandardOpenOption.CREATE_NEW);
        }
        System.out.println(Protocol.JSON.toJson(report));
        if (failure != null) throw new IOException("Shared publication probe failed", failure);
    }
}
