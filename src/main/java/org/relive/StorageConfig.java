package org.relive;

import com.google.gson.Strictness;
import com.google.gson.stream.JsonReader;
import com.google.gson.stream.JsonToken;
import org.yaml.snakeyaml.LoaderOptions;
import org.yaml.snakeyaml.Yaml;
import org.yaml.snakeyaml.constructor.SafeConstructor;

import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Set;

/** Storage locations and shared connection settings; credential values are never retained here. */
public record StorageConfig(Path cfsDirectory, URI l1Uri, URI endpoint, String region,
                            boolean pathStyle, String accessKeyEnv, String secretKeyEnv,
                            String sessionTokenEnv) {
    static final int HTTP_WORKERS = httpWorkers(System.getProperty("relive.http.workers", "4"));

    static int httpWorkers(String value) {
        int workers = Integer.parseInt(value);
        if (workers < 1 || workers > 4096) throw new IllegalArgumentException("HTTP workers must be 1..4096");
        return workers;
    }

    public StorageConfig {
        if (cfsDirectory == null) throw new IllegalArgumentException("Missing cfs_directory");
        cfsDirectory = cfsDirectory.toAbsolutePath().normalize();
        if (l1Uri == null || l1Uri.getScheme() == null || !Set.of("cos", "s3").contains(l1Uri.getScheme())
                || l1Uri.getHost() == null || !l1Uri.getHost().matches("[a-z0-9][a-z0-9.-]*[a-z0-9]")
                || l1Uri.getRawUserInfo() != null || l1Uri.getPort() != -1
                || l1Uri.getRawQuery() != null || l1Uri.getRawFragment() != null
                || !l1Uri.getRawPath().matches("/[A-Za-z0-9_.-]+(/[A-Za-z0-9_.-]+)*/?"))
            throw new IllegalArgumentException("l1_uri must be a cos:// or s3:// bucket URI with a nonempty prefix");
        for (String part : l1Uri.getPath().substring(1).split("/"))
            if (part.equals(".") || part.equals("..")) throw new IllegalArgumentException("Object prefix contains path traversal");
        if (endpoint == null || endpoint.getScheme() == null || !Set.of("https", "http").contains(endpoint.getScheme())
                || endpoint.getHost() == null || endpoint.getRawUserInfo() != null
                || endpoint.getRawQuery() != null || endpoint.getRawFragment() != null
                || !(endpoint.getPath().isEmpty() || endpoint.getPath().equals("/")))
            throw new IllegalArgumentException("Invalid object-storage endpoint");
        if (region == null || region.isBlank()) throw new IllegalArgumentException("Missing object-storage region");
        variable(accessKeyEnv, "access_key_env");
        variable(secretKeyEnv, "secret_key_env");
        if (sessionTokenEnv != null) variable(sessionTokenEnv, "session_token_env");
    }

    public static StorageConfig load(Path configuration) throws IOException {
        try {
            Path base = configuration.toAbsolutePath().normalize().getParent();
            Map<String, String> document = new LinkedHashMap<>();
            try (var reader = new JsonReader(Files.newBufferedReader(configuration))) {
                reader.setStrictness(Strictness.STRICT);
                reader.beginObject();
                while (reader.hasNext()) {
                    String key = reader.nextName();
                    if (reader.peek() != JsonToken.STRING) throw new IllegalArgumentException("Expected string for " + key);
                    if (document.putIfAbsent(key, reader.nextString()) != null)
                        throw new IllegalArgumentException("Duplicate storage setting: " + key);
                }
                reader.endObject();
                if (reader.peek() != JsonToken.END_DOCUMENT) throw new IllegalArgumentException("Trailing storage configuration");
            }
            if (!document.keySet().equals(Set.of("cfs_directory", "l1_uri", "runtime_config")))
                throw new IllegalArgumentException("Storage config requires only cfs_directory, l1_uri and runtime_config");
            Path directory = base.resolve(string(document, "cfs_directory"));
            URI uri = URI.create(string(document, "l1_uri"));
            Path runtime = base.resolve(string(document, "runtime_config"));
            var options = new LoaderOptions();
            options.setAllowDuplicateKeys(false);
            Map<?, ?> connection;
            try (var reader = Files.newBufferedReader(runtime)) {
                var yaml = new Yaml(new SafeConstructor(options));
                var root = map(yaml.load(reader), "runtime_config");
                var stores = map(root.get("object_storage"), "object_storage");
                connection = map(stores.get("cos".equals(uri.getScheme()) ? "cos" : "aws"), "object_storage connection");
            }
            for (Object key : connection.keySet())
                if (!Set.of("endpoint", "region", "addressing", "access_key_env", "secret_key_env", "session_token_env").contains(key))
                    throw new IllegalArgumentException("Unknown object-storage setting: " + key);
            String addressing = string(connection, "addressing");
            if (!Set.of("path", "virtual_hosted").contains(addressing))
                throw new IllegalArgumentException("Invalid object-storage addressing");
            var result = new StorageConfig(directory, uri, URI.create(string(connection, "endpoint")),
                    string(connection, "region"), addressing.equals("path"), string(connection, "access_key_env"),
                    string(connection, "secret_key_env"), connection.containsKey("session_token_env") ? string(connection, "session_token_env") : null);
            result.validateCfs();
            return result;
        } catch (RuntimeException invalid) {
            throw new IOException("Invalid Relive storage config: " + invalid.getMessage(), invalid);
        }
    }

    /** Reject an absent mount before any state directory can be created on the host disk. */
    public void validateCfs() throws IOException {
        Path existing = cfsDirectory;
        while (existing != null && !Files.exists(existing)) existing = existing.getParent();
        if (existing == null || !Files.isDirectory(existing))
            throw new IOException("cfs_directory requires an existing CFS/EFS parent directory");
        validateMount(existing.toRealPath(), Files.readString(Path.of("/proc/self/mountinfo")));
    }

    static void validateMount(Path directory, String mountInfo) throws IOException {
        Path selected = null;
        String type = null;
        Set<String> options = Set.of();
        for (String line : mountInfo.lines().toList()) {
            String[] halves = line.split(" - ", 2);
            if (halves.length != 2) throw new IOException("Invalid Linux mount information");
            String[] mount = halves[0].split(" "), filesystem = halves[1].split(" ");
            if (mount.length < 6 || filesystem.length < 3) throw new IOException("Invalid Linux mount information");
            Path path = Path.of(mount[4].replace("\\040", " ").replace("\\011", "\t")
                    .replace("\\012", "\n").replace("\\134", "\\"));
            if (directory.startsWith(path) && (selected == null || path.getNameCount() >= selected.getNameCount())) {
                selected = path;
                type = filesystem[0];
                options = new HashSet<>(java.util.List.of((mount[5] + "," + filesystem[2]).split(",")));
            }
        }
        boolean nfs4 = "nfs4".equals(type) || "nfs".equals(type)
                && options.stream().anyMatch(option -> option.matches("(?:nfsvers|vers)=4(?:\\.[0-9]+)?"));
        boolean localLocks = options.stream().anyMatch(option -> option.startsWith("local_lock=") && !option.equals("local_lock=none"));
        boolean diskCache = options.stream().anyMatch(option -> option.equals("fsc") || option.startsWith("fsc="));
        if (!nfs4 || !options.contains("rw") || options.contains("ro") || !options.contains("hard") || options.contains("soft") || options.contains("softerr")
                || !options.contains("noac") || !options.contains("lookupcache=none")
                || options.contains("nolock") || diskCache || localLocks)
            throw new IOException("cfs_directory requires a mounted CFS/EFS NFSv4 filesystem with hard,noac,lookupcache=none and remote locks; local storage, nolock and fsc are forbidden: " + directory);
    }

    public String bucket() { return l1Uri.getHost(); }
    public String objectPrefix() {
        String path = l1Uri.getPath().substring(1);
        return path.endsWith("/") ? path.substring(0, path.length() - 1) : path;
    }
    public String identity() { return endpoint + "\n" + region + "\n" + l1Uri.getScheme() + "://" + bucket() + "/" + objectPrefix(); }

    private static void variable(String value, String name) {
        if (value == null || !value.matches("[A-Za-z_][A-Za-z0-9_]*"))
            throw new IllegalArgumentException("Invalid credential variable: " + name);
    }
    private static Map<?, ?> map(Object value, String name) {
        if (!(value instanceof Map<?, ?> result)) throw new IllegalArgumentException("Missing " + name);
        return result;
    }
    private static String string(Map<?, ?> document, String name) {
        if (!(document.get(name) instanceof String value) || value.isBlank())
            throw new IllegalArgumentException("Missing " + name);
        return value;
    }
}
