package org.relive;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.SeekableByteChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.SecureDirectoryStream;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.Set;
import java.util.UUID;

import static java.nio.file.StandardOpenOption.*;
import static java.nio.file.StandardCopyOption.*;

/** Explicit NFS diagnostic: compare identical forced metadata publication through paths or open directories. */
public final class MetadataProbe {
    public static void main(String[] args) throws Exception {
        if (args.length != 1) throw new IllegalArgumentException("FRESH_NFS_OUTPUT");
        Path output = Path.of(args[0]).toAbsolutePath();
        if (!Files.getFileStore(output.getParent()).type().startsWith("nfs"))
            throw new IOException("Metadata probe requires NFS; no local fallback");
        Files.createDirectory(output);
        var report = new LinkedHashMap<String, Object>();
        var cases = new ArrayList<Object>();
        report.put("status", "failed"); report.put("cases", cases);
        report.put("scope", "Four serial cases, four 128-byte replacements each; warm file data, no COS or service-throughput claim");
        long start = System.nanoTime();
        try {
            for (String name : new String[]{"path-first", "relative-first", "relative-second", "path-second"}) {
                boolean relative = name.startsWith("relative");
                Path directory = Files.createDirectory(output.resolve(name));
                var result = new LinkedHashMap<String, Object>(); cases.add(result);
                result.put("name", name);
                var writes = new ArrayList<Double>(); var reads = new ArrayList<Double>();
                result.put("publication_ms", writes); result.put("verified_read_ms", reads);
                try (var opened = Files.newDirectoryStream(directory);
                     var force = FileChannel.open(directory, READ)) {
                    if (!(opened instanceof SecureDirectoryStream<Path> secure))
                        throw new IOException("Provider lacks directory-relative operations");
                    result.put("mountstats_before", Files.readString(Path.of("/proc/self/mountstats")));
                    for (int i = 0; i < 4; i++) {
                        if (System.nanoTime() - start > 120_000_000_000L)
                            throw new IOException("Metadata probe exceeded 120 seconds");
                        byte[] expected = new byte[128]; Arrays.fill(expected, (byte) (i + 1));
                        Path temporary = Path.of(UUID.randomUUID() + ".pending"), target = Path.of("published");
                        long began = System.nanoTime();
                        try (var channel = relative ? secure.newByteChannel(temporary, Set.of(CREATE_NEW, WRITE))
                                : FileChannel.open(directory.resolve(temporary), CREATE_NEW, WRITE)) {
                            if (!(channel instanceof FileChannel file)) throw new IOException("Provider lacks file force");
                            ByteBuffer bytes = ByteBuffer.wrap(expected);
                            while (bytes.hasRemaining()) if (file.write(bytes) <= 0) throw new IOException("Write made no progress");
                            file.force(true);
                        }
                        if (relative) { secure.move(temporary, secure, target); force.force(true); }
                        else {
                            Files.move(directory.resolve(temporary), directory.resolve(target), ATOMIC_MOVE, REPLACE_EXISTING);
                            TestStores.forceDirectory(directory);
                        }
                        writes.add((System.nanoTime() - began) / 1e6);
                        began = System.nanoTime();
                        try (SeekableByteChannel channel = relative ? secure.newByteChannel(target, Set.of(READ))
                                : FileChannel.open(directory.resolve(target), READ)) {
                            ByteBuffer actual = ByteBuffer.allocate(129);
                            while (actual.hasRemaining()) {
                                int count = channel.read(actual);
                                if (count < 0) break;
                                if (count == 0) throw new IOException("Read made no progress");
                            }
                            if (actual.position() != 128 || !Arrays.equals(expected, Arrays.copyOf(actual.array(), 128)))
                                throw new IOException("Publication readback differs");
                        }
                        reads.add((System.nanoTime() - began) / 1e6);
                    }
                    result.put("mountstats_after", Files.readString(Path.of("/proc/self/mountstats")));
                }
                byte[] retained = Files.readAllBytes(directory.resolve("published"));
                if (retained.length != 128) throw new IOException("Reopened publication length differs");
                for (byte value : retained) if (value != 4) throw new IOException("Reopened publication content differs");
            }
            report.put("status", "passed");
        } catch (Throwable error) { report.put("first_error", error.toString()); throw error; }
        finally {
            report.put("seconds", (System.nanoTime() - start) / 1e9);
            report.put("process_status", Files.readString(Path.of("/proc/self/status")));
            Files.writeString(output.resolve("report.json"), Protocol.JSON.toJson(report) + "\n", CREATE_NEW, WRITE);
        }
        System.out.println("Metadata publication/readback checks passed; see " + output.resolve("report.json"));
    }
}
