package org.relive;

import org.yaml.snakeyaml.LoaderOptions;
import org.yaml.snakeyaml.Yaml;
import org.yaml.snakeyaml.constructor.SafeConstructor;

import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Configuration for the embedded client and its metadata connection. Whole records are limited by
 * {@code maxRecordBytes}; a segment rotates at either {@code segmentRows} or {@code segmentBytes}.
 * Maintenance sets its output size separately through {@link Maintenance#sstBytes}.
 */
public record ReliveClientConfig(Path cfsRoot, String index, List<String> shards, Database metastore,
                                 int publicationAttempts, int fileVisibilityTimeoutMillis, int maxRecordBytes,
                                 long segmentBytes, long segmentRows, int prepareTimeoutMillis, long readCacheBytes, int readAheadBytes,
                                 ObjectStorage objectStore, Maintenance maintenance, Reads reads, GroupCommit groupCommit) {
    public static final long MIB = 1L << 20;
    public static final long DEFAULT_SEGMENT_ROWS = 1_200_000, DEFAULT_SEGMENT_BYTES = 256 * MIB;
    /** Minimum preparation budget beyond the mandatory READY wait. */
    static final long PREPARATION_ALLOWANCE_MS = 1000;

    /** The target ends the optional wait. All queued requests that fit can still share a record. */
    public record GroupCommit(int maxWaitMicros, int targetRequests) {
        public static final GroupCommit DEFAULTS = new GroupCommit(0, 4);

        public GroupCommit {
            if (maxWaitMicros < 0 || maxWaitMicros > 100_000 || targetRequests < 2 || targetRequests > SegmentFormat.MAX_ROWS)
                throw new IllegalArgumentException("group_commit requires max_wait_us 0..100000 and target_requests 2..10000");
        }
    }

    /** Existing callers keep immediate grouping. */
    public ReliveClientConfig(Path cfsRoot, String index, List<String> shards, Database metastore,
                              int publicationAttempts, int fileVisibilityTimeoutMillis, int maxRecordBytes,
                              long segmentBytes, long segmentRows, int prepareTimeoutMillis, long readCacheBytes, int readAheadBytes,
                              ObjectStorage objectStore, Maintenance maintenance, Reads reads) {
        this(cfsRoot, index, shards, metastore, publicationAttempts, fileVisibilityTimeoutMillis, maxRecordBytes, segmentBytes,
                segmentRows, prepareTimeoutMillis, readCacheBytes, readAheadBytes, objectStore, maintenance, reads, GroupCommit.DEFAULTS);
    }

    /** Every setting but {@code reads}, which takes its defaults. */
    public ReliveClientConfig(Path cfsRoot, String index, List<String> shards, Database metastore,
                              int publicationAttempts, int fileVisibilityTimeoutMillis, int maxRecordBytes,
                              long segmentBytes, long segmentRows, int prepareTimeoutMillis, long readCacheBytes, int readAheadBytes,
                              ObjectStorage objectStore, Maintenance maintenance) {
        this(cfsRoot, index, shards, metastore, publicationAttempts, fileVisibilityTimeoutMillis, maxRecordBytes, segmentBytes, segmentRows,
                prepareTimeoutMillis, readCacheBytes, readAheadBytes, objectStore, maintenance, Reads.DEFAULTS);
    }

    /**
     * How reads find segment tails and layouts.
     * <ul>
     *   <li>{@code tailReads}: {@code adaptive} takes the durable end of a writer in this process and reads it through
     *   the page cache, and reads other segments exactly with uncached reads; {@code uncached} keeps the block-aligned
     *   uncached reads for every growing segment.</li>
     *   <li>{@code sameMount}: {@code page_cache} lets adaptive reads of a writer in another process of this host
     *   that uses the same mount superblock take this host's file size and page cache instead of an uncached read;
     *   {@code direct} reads them uncached like any other process's.</li>
     *   <li>{@code queryMaxMillis} (Q): a read that runs longer fails instead of returning rows.</li>
     *   <li>{@code retiredGraceMillis} (G) and {@code clockSkewMillis} (ε): a file replaced by a published event stays
     *   readable for G after the publication, which must exceed A + Q + ε, where A is the index-level
     *   {@link MetaStore#LAYOUT_MAX_AGE_MS}, for a read that began on the last layout
     *   listing it.</li>
     *   <li>{@code layoutCacheBytes}: the process's shared layouts, by estimated heap size, beyond which the least recently
     *   used other shards drop theirs; layouts that running reads hold are not freed. The largest value among the
     *   process's clients applies.</li>
     * </ul>
     */
    public record Reads(String tailReads, String sameMount, long queryMaxMillis,
                        long retiredGraceMillis, long clockSkewMillis, long layoutCacheBytes) {
        public static final Reads DEFAULTS = new Reads("adaptive", "direct", 600_000, 900_000, 5_000, 1L << 30);

        public Reads {
            if (!java.util.Set.of("adaptive", "uncached").contains(tailReads) || !java.util.Set.of("direct", "page_cache").contains(sameMount)
                    || queryMaxMillis < 1_000 || queryMaxMillis > 86_400_000
                    || clockSkewMillis < 0 || clockSkewMillis > 600_000 || layoutCacheBytes < MIB)
                throw new IllegalArgumentException("Invalid read settings");
            if (retiredGraceMillis <= MetaStore.LAYOUT_MAX_AGE_MS + queryMaxMillis + clockSkewMillis)
                throw new IllegalArgumentException("retired_grace_ms must exceed the index layout maximum age + query_max_ms + clock_skew_ms");
        }

        boolean adaptive() { return tailReads.equals("adaptive"); }
        boolean pageCacheOnSameMount() { return adaptive() && sameMount.equals("page_cache"); }
    }

    public ReliveClientConfig {
        if (groupCommit == null) throw new IllegalArgumentException("Missing group commit settings");
        cfsRoot = cfsRoot.toAbsolutePath().normalize();
        MetaStore.identifier(index);
        shards = MetaStore.routing(shards);
        if (metastore == null || publicationAttempts < 1 || publicationAttempts > 100
                || fileVisibilityTimeoutMillis < 1 || fileVisibilityTimeoutMillis > 120_000)
            throw new IllegalArgumentException("Invalid publication or file visibility settings");
        // durable already includes the magic header. Before the final record it is at most segmentBytes - 1;
        // adding one maximum record must still fit the maintenance reader's complete-segment limit.
        if (maxRecordBytes < 64 * 1024 || maxRecordBytes > SegmentFormat.MAX_PAYLOAD_BYTES || segmentBytes < 64 * 1024
                || segmentRows < 1 || segmentRows > Long.MAX_VALUE - SegmentFormat.MAX_ROWS + 1
                || segmentBytes > SegmentFormat.MAX_SEGMENT_BYTES - maxRecordBytes - SegmentFormat.OVERHEAD + 1)
            throw new IllegalArgumentException("Invalid record or segment limits");
        if (prepareTimeoutMillis <= MetaStore.READY_WAIT_MS + PREPARATION_ALLOWANCE_MS || prepareTimeoutMillis > 600_000)
            throw new IllegalArgumentException("prepare_timeout_ms must exceed " + (MetaStore.READY_WAIT_MS + PREPARATION_ALLOWANCE_MS)
                    + " ms and be at most 600000 ms");
        if (readCacheBytes < 16 * MIB || readAheadBytes < 16 * 1024 || readAheadBytes > 64 * MIB || maintenance == null
                || reads == null)
            throw new IllegalArgumentException("Invalid cache, read-ahead, maintenance or read settings");
    }

    /** Level-1 storage is absent and every other setting has its default. */
    public ReliveClientConfig(Path cfsRoot, String index, List<String> shards, Database metastore,
                              int publicationAttempts, int fileVisibilityTimeoutMillis) {
        this(cfsRoot, index, shards, metastore, publicationAttempts, fileVisibilityTimeoutMillis,
                SegmentFormat.MAX_PAYLOAD_BYTES, DEFAULT_SEGMENT_BYTES, DEFAULT_SEGMENT_ROWS, 30_000, 512 * MIB, 256 * 1024, null, Maintenance.DEFAULTS);
    }

    /** S3-compatible storage for level-1 SSTs; keys are {@code prefix/storage-id/file-id.sst}. */
    public record ObjectStorage(URI endpoint, String region, String bucket, String prefix, boolean pathStyle,
                                String accessKeyEnv, String secretKeyEnv, String sessionTokenEnv) {
        public ObjectStorage {
            if (region == null || region.isBlank() || bucket == null || !bucket.matches("[a-z0-9.-]{3,63}")
                    || prefix == null || prefix.startsWith("/") || prefix.endsWith("/") || prefix.contains("//"))
                throw new IllegalArgumentException("Invalid object storage settings");
            for (var name : new String[]{accessKeyEnv, secretKeyEnv})
                if (name == null || !name.matches("[A-Za-z_][A-Za-z0-9_]*"))
                    throw new IllegalArgumentException("Object storage needs credential environment variable names");
            if (sessionTokenEnv != null && !sessionTokenEnv.matches("[A-Za-z_][A-Za-z0-9_]*"))
                throw new IllegalArgumentException("Invalid credential environment variable name");
        }
    }

    /**
     * Limits and triggers of one maintenance round. A flush reads its inputs with {@code flushConcurrency} files
     * open at once and at most {@code flushReadBytes} of undecoded input in memory; {@code flushMaxInputBytes}
     * bounds the decoded rows it holds.
     */
    public record Maintenance(int flushMinSegments, long flushMinBytes, long flushMaxWaitMillis, long flushMaxInputBytes,
                              int flushConcurrency, long flushReadBytes,
                              int lowerMinRuns, long lowerMinBytes, long lowerMaxInputBytes, long sstBytes,
                              int checkpointEvents, long maxRuntimeMillis, long leaseMillis, long staleSegmentMillis,
                              long lowerBatchBytes) {
        public Maintenance(int flushMinSegments, long flushMinBytes, long flushMaxWaitMillis, long flushMaxInputBytes,
                           int flushConcurrency, long flushReadBytes, int lowerMinRuns, long lowerMinBytes,
                           long lowerMaxInputBytes, long sstBytes, int checkpointEvents, long maxRuntimeMillis,
                           long leaseMillis, long staleSegmentMillis) {
            this(flushMinSegments, flushMinBytes, flushMaxWaitMillis, flushMaxInputBytes, flushConcurrency, flushReadBytes,
                    lowerMinRuns, lowerMinBytes, lowerMaxInputBytes, sstBytes, checkpointEvents, maxRuntimeMillis,
                    leaseMillis, staleSegmentMillis, lowerMaxInputBytes);
        }

        public static final Maintenance DEFAULTS = new Maintenance(4, 64 * MIB, 60_000, 64 * MIB, 4, 64 * MIB,
                4, 256 * MIB, 512 * MIB, 64 * MIB, 256, 600_000, 60_000, 3_600_000);

        public Maintenance {
            if (flushMinSegments < 1 || flushMinBytes < 1 || flushMaxWaitMillis < 0 || flushMaxInputBytes < 1
                    || flushConcurrency < 1 || flushConcurrency > 64 || flushReadBytes < MIB
                    || flushReadBytes > Integer.MAX_VALUE
                    || lowerBatchBytes < 1 || lowerBatchBytes > lowerMaxInputBytes
                    || lowerMinRuns < 1 || lowerMinBytes < 1 || lowerMaxInputBytes < 1 || sstBytes < 1 << 16
                    || checkpointEvents < 1 || maxRuntimeMillis < 1_000 || leaseMillis < 1_000
                    || staleSegmentMillis < 0)
                throw new IllegalArgumentException("Invalid maintenance settings");
        }
    }

    public record Database(String backend, String table, String namespace, URI endpoint, String region,
                           String accessKeyEnv, String secretKeyEnv, String sessionTokenEnv,
                           int requestTimeoutMillis, int retries) {
        public Database {
            if (!"dynamodb".equals(backend) || table == null || !table.matches("[A-Za-z0-9_.-]{3,255}")
                    || region == null || region.isBlank() || requestTimeoutMillis < 1
                    || requestTimeoutMillis > 60_000 || retries < 0 || retries > 10)
                throw new IllegalArgumentException("Invalid DynamoDB connection settings");
            MetaStore.identifier(namespace);
            if ((accessKeyEnv == null) != (secretKeyEnv == null) || accessKeyEnv == null && sessionTokenEnv != null)
                throw new IllegalArgumentException("Credential variable names must specify an access and secret key");
            for (var name : new String[]{accessKeyEnv, secretKeyEnv, sessionTokenEnv})
                if (name != null && !name.matches("[A-Za-z_][A-Za-z0-9_]*"))
                    throw new IllegalArgumentException("Invalid credential environment variable name");
            if (endpoint != null) {
                boolean loopback = Set.of("127.0.0.1", "localhost", "[::1]").contains(
                        endpoint.getHost() == null ? "" : endpoint.getHost());
                if (endpoint.getHost() == null || endpoint.getRawUserInfo() != null || endpoint.getRawQuery() != null
                        || endpoint.getRawFragment() != null || !Set.of("", "/").contains(endpoint.getPath())
                        || !("https".equals(endpoint.getScheme()) || loopback && "http".equals(endpoint.getScheme())))
                    throw new IllegalArgumentException("A DynamoDB endpoint must use HTTPS or loopback HTTP");
            }
        }

    }

    public static ReliveClientConfig load(Path path) throws IOException {
        var options = new LoaderOptions();
        options.setAllowDuplicateKeys(false);
        try (var reader = Files.newBufferedReader(path)) {
            var root = settings(new Yaml(new SafeConstructor(options)).load(reader), Set.of(
                    "cfs_root", "index", "shards", "metastore", "publication_attempts", "file_visibility_timeout_ms",
                    "max_record_bytes", "segment_bytes", "segment_rows", "prepare_timeout_ms", "read_cache_bytes", "read_ahead_bytes",
                    "object_store", "maintenance", "reads", "group_commit"));
            var database = settings(root.get("metastore"), Set.of("backend", "table", "namespace", "endpoint", "region",
                    "access_key_env", "secret_key_env", "session_token_env", "request_timeout_ms", "retries"));
            String endpoint = optionalString(database, "endpoint");
            if (!(root.get("shards") instanceof List<?> shards))
                throw new IllegalArgumentException("Missing shards");
            return new ReliveClientConfig(path.toAbsolutePath().getParent().resolve(string(root, "cfs_root")),
                    string(root, "index"), shards.stream().map(String.class::cast).toList(),
                    new Database(string(database, "backend"), string(database, "table"), string(database, "namespace"),
                            endpoint == null ? null : URI.create(endpoint), string(database, "region"),
                            optionalString(database, "access_key_env"), optionalString(database, "secret_key_env"),
                            optionalString(database, "session_token_env"), integer(database, "request_timeout_ms", 2_000),
                            integer(database, "retries", 2)),
                    integer(root, "publication_attempts", 12), integer(root, "file_visibility_timeout_ms", 5_000),
                    integer(root, "max_record_bytes", SegmentFormat.MAX_PAYLOAD_BYTES), number(root, "segment_bytes", DEFAULT_SEGMENT_BYTES),
                    number(root, "segment_rows", DEFAULT_SEGMENT_ROWS),
                    integer(root, "prepare_timeout_ms", 30_000), number(root, "read_cache_bytes", 512 * MIB),
                    integer(root, "read_ahead_bytes", 256 * 1024), objectStorage(root), maintenance(root), reads(root), groupCommit(root));
        } catch (RuntimeException invalid) {
            throw new IOException("Invalid embedded Relive configuration: " + invalid.getMessage(), invalid);
        }
    }

    /**
     * Requires a writable, hard-mounted NFSv4 filesystem with ordinary attribute and lookup caching:
     * the protocol publishes immutable files, so disabling the caches only adds round trips.
     */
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
                options = new HashSet<>(List.of((mount[5] + "," + filesystem[2]).split(",")));
            }
        }
        boolean nfs4 = "nfs4".equals(type) || "nfs".equals(type)
                && options.stream().anyMatch(option -> option.matches("(?:nfsvers|vers)=4(?:\\.[0-9]+)?"));
        if (!nfs4 || !options.contains("rw") || options.contains("ro") || !options.contains("hard")
                || options.contains("soft") || options.contains("softerr"))
            throw new IOException("cfs_root requires a writable, hard-mounted NFSv4 filesystem: " + directory);
        if (options.contains("noac") || options.contains("lookupcache=none") || options.contains("actimeo=0"))
            throw new IOException("cfs_root must keep NFS attribute and lookup caching (no noac, lookupcache=none or actimeo=0): " + directory);
    }

    private static ObjectStorage objectStorage(Map<?, ?> root) {
        if (!root.containsKey("object_store")) return null;
        var store = settings(root.get("object_store"), Set.of("endpoint", "region", "bucket", "prefix", "addressing",
                "access_key_env", "secret_key_env", "session_token_env"));
        String endpoint = optionalString(store, "endpoint");
        return new ObjectStorage(endpoint == null ? null : URI.create(endpoint), string(store, "region"), string(store, "bucket"),
                store.containsKey("prefix") ? string(store, "prefix") : "",
                "path".equals(store.containsKey("addressing") ? string(store, "addressing") : "virtual_hosted"),
                string(store, "access_key_env"), string(store, "secret_key_env"), optionalString(store, "session_token_env"));
    }

    private static Maintenance maintenance(Map<?, ?> root) {
        if (!root.containsKey("maintenance")) return Maintenance.DEFAULTS;
        var values = settings(root.get("maintenance"), Set.of("flush_min_segments", "flush_min_bytes", "flush_max_wait_ms",
                "flush_max_input_bytes", "flush_concurrency", "flush_read_bytes", "lower_min_runs", "lower_min_bytes",
                "lower_max_input_bytes", "lower_batch_bytes", "sst_bytes", "checkpoint_events", "max_runtime_ms", "lease_ms", "stale_segment_ms"));
        var defaults = Maintenance.DEFAULTS;
        long limit = number(values, "lower_max_input_bytes", defaults.lowerMaxInputBytes());
        return new Maintenance(integer(values, "flush_min_segments", defaults.flushMinSegments()),
                number(values, "flush_min_bytes", defaults.flushMinBytes()), number(values, "flush_max_wait_ms", defaults.flushMaxWaitMillis()),
                number(values, "flush_max_input_bytes", defaults.flushMaxInputBytes()),
                integer(values, "flush_concurrency", defaults.flushConcurrency()),
                number(values, "flush_read_bytes", defaults.flushReadBytes()), integer(values, "lower_min_runs", defaults.lowerMinRuns()),
                number(values, "lower_min_bytes", defaults.lowerMinBytes()), limit,
                number(values, "sst_bytes", defaults.sstBytes()), integer(values, "checkpoint_events", defaults.checkpointEvents()),
                number(values, "max_runtime_ms", defaults.maxRuntimeMillis()), number(values, "lease_ms", defaults.leaseMillis()),
                number(values, "stale_segment_ms", defaults.staleSegmentMillis()), number(values, "lower_batch_bytes", limit));
    }

    private static Reads reads(Map<?, ?> root) {
        if (!root.containsKey("reads")) return Reads.DEFAULTS;
        var values = settings(root.get("reads"), Set.of("tail_reads", "same_mount", "query_max_ms", "retired_grace_ms", "clock_skew_ms", "layout_cache_bytes"));
        var defaults = Reads.DEFAULTS;
        return new Reads(values.containsKey("tail_reads") ? string(values, "tail_reads") : defaults.tailReads(),
                values.containsKey("same_mount") ? string(values, "same_mount") : defaults.sameMount(),
                number(values, "query_max_ms", defaults.queryMaxMillis()),
                number(values, "retired_grace_ms", defaults.retiredGraceMillis()),
                number(values, "clock_skew_ms", defaults.clockSkewMillis()),
                number(values, "layout_cache_bytes", defaults.layoutCacheBytes()));
    }

    private static GroupCommit groupCommit(Map<?, ?> root) {
        var defaults = GroupCommit.DEFAULTS;
        if (!root.containsKey("group_commit")) return defaults;
        var values = settings(root.get("group_commit"), Set.of("max_wait_us", "target_requests"));
        return new GroupCommit(integer(values, "max_wait_us", defaults.maxWaitMicros()),
                integer(values, "target_requests", defaults.targetRequests()));
    }

    private static long number(Map<?, ?> settings, String key, long fallback) {
        if (!settings.containsKey(key)) return fallback;
        if (settings.get(key) instanceof Integer value) return value;
        if (settings.get(key) instanceof Long value) return value;
        throw new IllegalArgumentException("Invalid integer " + key);
    }

    private static Map<?, ?> settings(Object value, Set<String> keys) {
        if (!(value instanceof Map<?, ?> map) || !keys.containsAll(map.keySet()))
            throw new IllegalArgumentException("Expected settings from " + keys);
        return map;
    }

    private static String string(Map<?, ?> settings, String key) {
        if (settings.get(key) instanceof String value && !value.isBlank()) return value;
        throw new IllegalArgumentException("Missing or invalid " + key);
    }

    private static String optionalString(Map<?, ?> settings, String key) {
        return settings.containsKey(key) ? string(settings, key) : null;
    }

    private static int integer(Map<?, ?> settings, String key, int fallback) {
        if (!settings.containsKey(key)) return fallback;
        if (settings.get(key) instanceof Integer value) return value;
        throw new IllegalArgumentException("Invalid integer " + key);
    }
}
