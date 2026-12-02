package org.relive;

import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.relive.MetaStore.IndexCatalog;
import org.relive.MetaStore.Lease;
import org.relive.MetaStore.Shard;
import software.amazon.awssdk.auth.credentials.EnvironmentVariableCredentialsProvider;
import software.amazon.awssdk.core.exception.ApiCallTimeoutException;
import software.amazon.awssdk.core.interceptor.Context;
import software.amazon.awssdk.core.interceptor.ExecutionAttributes;
import software.amazon.awssdk.core.interceptor.ExecutionInterceptor;
import software.amazon.awssdk.http.apache.ApacheHttpClient;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.TransactWriteItemsRequest;

import java.io.IOException;
import java.net.URI;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.*;

/** The client protocol on a mounted shared filesystem and a DynamoDB-compatible endpoint. */
public class ReliveClientIT {
    @Rule public TemporaryFolder temporary = new TemporaryFolder(cfsParent());
    private ReliveClientConfig config;
    private IndexCatalog catalog;
    private Shard shard;
    private static final Protocol.Scan ALL = new Protocol.Scan(null, false, null, false, false, 0);

    /** RELIVE_IT_CFS_ROOT places test storage on the mounted filesystem; otherwise it uses the local temporary directory. */
    private static java.io.File cfsParent() {
        String root = System.getenv("RELIVE_IT_CFS_ROOT");
        return root == null ? null : new java.io.File(root);
    }

    @Before public void initialize() throws Exception {
        String endpoint = System.getenv("RELIVE_DYNAMODB_ENDPOINT");
        assertNotNull("Set RELIVE_DYNAMODB_ENDPOINT and AWS signing credentials for DynamoDB Local", endpoint);
        var database = new ReliveClientConfig.Database("dynamodb", "relive_it", UUID.randomUUID().toString(),
                URI.create(endpoint), "us-east-1", "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", null, 2000, 2);
        config = new ReliveClientConfig(temporary.getRoot().toPath(), "demo", List.of("a", "b"), database, 12, 5000);
        try (var store = store()) {
            store.ensureTable(5000);
            catalog = ReliveClient.initialize(config, store);
        }
        shard = new Shard(config.index(), "a");
    }

    @Test public void appendsAreContiguousContendedAndResolvedByIdentity() throws Exception {
        try (var first = store(); var second = store()) {
            var head = first.head(shard);
            assertEquals(0, head.generation());
            var register = register();
            assertEquals(OptionalLong.of(1), first.append(shard, 0, register, null));
            assertEquals(OptionalLong.empty(), second.append(shard, 0, register(), null));
            assertEquals("a repeated publication resolves to its existing event", OptionalLong.of(1),
                    second.append(shard, 0, register, null));
            assertEquals(1, first.head(shard).generation());
            assertEquals(List.of(register), first.events(shard, 0, 1));
            assertEquals(0, first.head(new Shard(config.index(), "b")).generation());
            assertThrows(IOException.class, () -> first.head(new Shard(config.index(), "c")));
            // A late landing cannot be duplicated: the outcome is unknown only until the event is found.
            var timeout = new AppendTimeout(true);
            try (var flaky = intercepted(timeout)) {
                assertEquals(OptionalLong.of(2), flaky.append(shard, 1, register(), null));
            }
            var lost = register();
            try (var flaky = intercepted(new AppendTimeout(false))) {
                var failure = assertThrows(IOException.class, () -> flaky.append(shard, 2, lost, null));
                assertTrue(failure.getMessage().contains("outcome unavailable"));
            }
            assertEquals(OptionalLong.empty(), first.find(shard, lost.id()));
            assertEquals(OptionalLong.of(3), first.append(shard, 2, lost, null));
            assertEquals(OptionalLong.of(3), first.find(shard, lost.id()));
            // A retry of a landed event at a later head reports its original generation instead of appending again.
            first.append(shard, 3, register(), null).orElseThrow();
            assertEquals(OptionalLong.of(3), second.append(shard, 4, lost, null));
            assertEquals(4, first.head(shard).generation());
        }
    }

    private static LayoutEvent.Ready register() {
        return new LayoutEvent.Ready(UUID.randomUUID(), UUID.randomUUID(), "it", System.currentTimeMillis());
    }

    @Test public void maintenanceLeasesFencePublication() throws Exception {
        try (var store = store(); var other = store()) {
            var lease = store.acquire(shard, "one", 60_000).orElseThrow();
            assertTrue(other.acquire(shard, "two", 60_000).isEmpty());
            assertTrue(store.renew(lease, 60_000));
            assertEquals(OptionalLong.of(1), store.append(shard, 0, register(), lease));
            // An expired holder loses the token to its successor; its late publication is rejected.
            store.release(lease);
            var successor = other.acquire(shard, "two", 60_000).orElseThrow();
            assertTrue(successor.token() > lease.token());
            assertFalse(store.renew(lease, 60_000));
            assertThrows(MetaStore.LeaseLost.class, () -> store.append(shard, 1, register(), lease));
            assertEquals(OptionalLong.of(2), other.append(shard, 1, register(), successor));
            other.release(successor);
            store.release(lease);
            assertTrue(store.acquire(shard, "three", 1).isPresent());
            Thread.sleep(20);
            assertTrue(other.acquire(shard, "four", 60_000).isPresent());
        }
    }

    @Test public void checkpointsBoundTheLayoutReadAndSupersedeEarlierPages() throws Exception {
        try (var store = store()) {
            var layout = Layout.EMPTY;
            for (int i = 1; i <= 600; i++) {
                var event = register();
                store.append(shard, i - 1, event, null).orElseThrow();
                layout = layout.apply(event);
            }
            store.writeCheckpoint(shard, layout);
            var head = store.head(shard);
            assertEquals(600, head.checkpoint());
            var restored = store.checkpoint(head);
            assertEquals(layout, restored);
            // Another writer's checkpoint of the same generation has its own pages and is not named.
            store.writeCheckpoint(shard, layout);
            assertEquals(head, store.head(shard));
            assertEquals(layout, store.checkpoint(store.head(shard)));
            var after = register();
            store.append(shard, 600, after, null).orElseThrow();
            // A reader applies only the events after the checkpoint and reaches the same layout as a full replay.
            assertEquals(List.of(after), store.events(shard, 600, 601));
            store.writeCheckpoint(shard, Layout.EMPTY.apply(register())); // Older than the named checkpoint: ignored.
            assertEquals(600, store.head(shard).checkpoint());
        }
    }

    @Test public void bindingIsDecidedOnce() throws Exception {
        try (var store = store(); var other = store()) {
            store.bind(config.index(), "trace-a");
            other.bind(config.index(), "trace-a");
            assertThrows(MetaStore.BindingConflict.class, () -> other.bind(config.index(), "trace-b"));
        }
    }

    @Test public void initializationIsOnceAndFormatIsChecked() throws Exception {
        try (var store = store()) {
            assertEquals(catalog, store.catalog(config.index()).orElseThrow());
            assertEquals(catalog, store.initialize(new IndexCatalog(config.index(), UUID.randomUUID(), List.of("a", "c"))));
        }
        var db = config.metastore();
        try (var raw = DynamoDbClient.builder().endpointOverride(db.endpoint()).region(Region.of(db.region()))
                .credentialsProvider(EnvironmentVariableCredentialsProvider.create()).build()) {
            var key = Map.of("pk", AttributeValue.builder().s(db.namespace() + "#legacy").build(),
                    "sk", AttributeValue.builder().s("catalog").build());
            var item = new java.util.HashMap<>(key);
            item.put("storage_id", AttributeValue.builder().s(UUID.randomUUID().toString()).build());
            item.put("shards", AttributeValue.builder().l(AttributeValue.builder().s("a").build()).build());
            raw.putItem(r -> r.tableName(db.table()).item(item));
            try (var store = store()) {
                var failure = assertThrows(IOException.class, () -> store.catalog("legacy"));
                assertTrue(failure.getMessage().contains("unsupported storage format"));
            }
        }
    }

    @Test public void preparesManyShardsBeforePublishingAndNeverResetsAWinnersHead() throws Exception {
        var ids = new ArrayList<String>();
        for (int i = 0; i < 256; i++) ids.add(String.format(java.util.Locale.ROOT, "s%03d", i));
        var original = new IndexCatalog("many", UUID.randomUUID(), ids);
        var winner = new IndexCatalog("many", UUID.randomUUID(), ids);
        var interrupted = new AtomicBoolean();
        var interleaving = new ExecutionInterceptor() {
            @Override public void afterExecution(Context.AfterExecution context, ExecutionAttributes attributes) {
                if (context.request() instanceof TransactWriteItemsRequest && interrupted.compareAndSet(false, true)) {
                    try (var other = store()) {
                        assertTrue(other.catalog("many").isEmpty());
                        assertThrows(IOException.class, () -> other.head(new Shard("many", ids.get(0))));
                        assertEquals(winner, other.initialize(winner));
                        assertEquals(OptionalLong.of(1), other.append(new Shard("many", ids.get(200)), 0, register(), null));
                    } catch (IOException error) { throw new AssertionError(error); }
                }
            }
        };
        try (var initializer = intercepted(interleaving)) { assertEquals(winner, initializer.initialize(original)); }
        assertTrue(interrupted.get());
        try (var reader = store()) {
            assertEquals(winner, reader.catalog("many").orElseThrow());
            for (String id : ids) assertEquals(id.equals(ids.get(200)) ? 1 : 0, reader.head(new Shard("many", id)).generation());
        }
    }

    @Test public void incompleteInitializationStaysInvisibleAndCanBeRetried() throws Exception {
        var ids = new ArrayList<String>();
        for (int i = 0; i < 128; i++) ids.add("s" + i);
        var candidate = new IndexCatalog("interrupted", UUID.randomUUID(), ids);
        try (var initializer = intercepted(new AppendTimeout(true))) {
            assertThrows(MetaStore.UnknownOutcome.class, () -> initializer.initialize(candidate));
        }
        try (var reader = store()) {
            assertTrue(reader.catalog(candidate.index()).isEmpty());
            assertEquals(candidate, reader.initialize(candidate));
            for (String id : ids) assertEquals(0, reader.head(new Shard(candidate.index(), id)).generation());
        }
    }

    @Test public void aRacedInitializerUsesTheWinnersDirectoryAndRemovesItsOwn() throws Exception {
        var raced = new ReliveClientConfig(config.cfsRoot(), "raced", config.shards(), config.metastore(), 12, 5000);
        var before = directories();
        var winner = new AtomicReference<IndexCatalog>();
        // The other initializer publishes between this one's shard preparation and its catalog publication.
        var interleaving = new ExecutionInterceptor() {
            @Override public void afterExecution(Context.AfterExecution context, ExecutionAttributes attributes) {
                if (context.request() instanceof TransactWriteItemsRequest && winner.get() == null) {
                    try (var other = store()) {
                        winner.set(ReliveClient.initialize(raced, other));
                    } catch (IOException error) { throw new AssertionError(error); }
                }
            }
        };
        IndexCatalog catalog;
        try (var initializer = intercepted(interleaving)) { catalog = ReliveClient.initialize(raced, initializer); }
        assertEquals(winner.get(), catalog);
        assertEquals(Set.of(catalog.storageId().toString()), added(before));
    }

    @Test public void anInterruptedInitializationIsCompletedWithOneDirectory() throws Exception {
        var interrupted = new ReliveClientConfig(config.cfsRoot(), "retried", config.shards(), config.metastore(), 12, 5000);
        var before = directories();
        IndexCatalog catalog;
        // The shard preparation lands but reports a timeout; the retry publishes the same candidate.
        try (var initializer = intercepted(new AppendTimeout(true))) { catalog = ReliveClient.initialize(interrupted, initializer); }
        try (var reader = store()) { assertEquals(catalog, reader.catalog("retried").orElseThrow()); }
        assertEquals(Set.of(catalog.storageId().toString()), added(before));
    }

    private Set<String> directories() throws IOException {
        try (var entries = java.nio.file.Files.list(config.cfsRoot())) {
            return entries.map(path -> path.getFileName().toString()).collect(java.util.stream.Collectors.toSet());
        }
    }

    private Set<String> added(Set<String> before) throws IOException {
        var after = new java.util.HashSet<>(directories());
        after.removeAll(before);
        return after;
    }

    @Test public void aLostCatalogCannotRebindAcknowledgedData() throws Exception {
        try (var writer = client()) { writer.write("a", write("01", 1, "aa")); }
        var db = config.metastore();
        try (var raw = DynamoDbClient.builder().endpointOverride(db.endpoint()).region(Region.of(db.region()))
                .credentialsProvider(EnvironmentVariableCredentialsProvider.create()).build()) {
            var key = Map.of("pk", AttributeValue.builder().s(db.namespace() + "#" + config.index()).build(),
                    "sk", AttributeValue.builder().s("catalog").build());
            raw.deleteItem(r -> r.tableName(db.table()).key(key));
        }
        try (var initializer = store()) {
            assertThrows(IOException.class, () -> initializer.initialize(new IndexCatalog(config.index(), UUID.randomUUID(), config.shards())));
        }
    }

    /** Acknowledged writes are visible to a reader with an independent NFS client cache when RELIVE_IT_PEER_ROOT names one. */
    @Test public void acknowledgedWritesAreVisibleThroughAnIndependentMount() throws Exception {
        String peer = System.getenv("RELIVE_IT_PEER_ROOT"), own = System.getenv("RELIVE_IT_CFS_ROOT");
        org.junit.Assume.assumeTrue("Set RELIVE_IT_PEER_ROOT to a separately mounted view of RELIVE_IT_CFS_ROOT", peer != null && own != null);
        var relative = Path.of(own).toRealPath().relativize(temporary.getRoot().toPath().toRealPath());
        var readerConfig = new ReliveClientConfig(Path.of(peer).resolve(relative), config.index(), config.shards(), config.metastore(), 12, 5000);
        try (var writer = client(); var reader = ReliveClient.open(readerConfig, store())) {
            for (int i = 0; i < 25; i++) {
                writer.write("a", write(key(i), 5, "aa"));
                assertEquals("row " + i, i + 1, read(reader, 9).size());
            }
            // The reader's held descriptor was opened before these rows existed.
            writer.write("a", write(key(99), 6, "bb"));
            assertEquals(List.of(new Protocol.Entry(key(99), 6, "bb")), read(reader, 9, new Protocol.Scan(key(99), true, key(99), true, false, 1)));
        }
        try (var reader = ReliveClient.open(readerConfig, store())) { assertEquals(26, read(reader, 9).size()); }
    }

    /**
     * Observed reads through an independent mount (RELIVE_IT_PEER_ROOT): each returns a prefix of every segment,
     * never a row past what an earlier read of the same reader showed missing in between, and once writes stop the
     * reader sees every acknowledged row within the mount's attribute cache timeout (acregmax, 60 s by default). The
     * time to converge is printed: it measures this mount's attribute cache, not Relive.
     */
    @Test public void observedReadsThroughAnIndependentMountConvergeAfterWritesStop() throws Exception {
        String peer = System.getenv("RELIVE_IT_PEER_ROOT"), own = System.getenv("RELIVE_IT_CFS_ROOT");
        org.junit.Assume.assumeTrue("Set RELIVE_IT_PEER_ROOT to a separately mounted view of RELIVE_IT_CFS_ROOT", peer != null && own != null);
        var relative = Path.of(own).toRealPath().relativize(temporary.getRoot().toPath().toRealPath());
        var readerConfig = new ReliveClientConfig(Path.of(peer).resolve(relative), config.index(), config.shards(), config.metastore(), 12, 5000);
        var observed = Protocol.Consistency.observed(60_000);
        int rows = 40;
        try (var writer = client(); var reader = ReliveClient.open(readerConfig, store())) {
            writer.write("a", write(key(0), 5, "aa"));
            int seen = 0;
            for (int i = 1; i < rows; i++) {
                writer.write("a", write(key(i), 5, "aa"));
                var found = read(reader, 9, observed);
                // One writer appends keys in order: any prefix of its segment is a prefix of the keys.
                for (int k = 0; k < found.size(); k++) assertEquals(key(k), found.get(k).key());
                assertTrue("an observed read never moves backwards", found.size() >= seen);
                seen = found.size();
            }
            long stopped = System.nanoTime();
            int queries = 0;
            while (true) {
                var found = read(reader, 9, observed);
                queries++;
                for (int k = 0; k < found.size(); k++) assertEquals(key(k), found.get(k).key());
                if (found.size() == rows) break;
                assertTrue("not converged after 90 s: " + found.size() + " of " + rows,
                        System.nanoTime() - stopped < TimeUnit.SECONDS.toNanos(90));
                Thread.sleep(100);
            }
            System.out.printf("observed-convergence-ms %.1f queries %d seen-before-stop %d of %d%n",
                    (System.nanoTime() - stopped) / 1e6, queries, seen, rows);
        }
    }

    private static List<Protocol.Entry> read(ReliveClient client, long ts, Protocol.Consistency consistency) throws IOException {
        var found = new ArrayList<Protocol.Entry>();
        client.stream("a", new Protocol.Read(ts, List.of(ALL)), new ReliveClient.ReadSink() {
            @Override public void begin(long observed, int count) { assertEquals(ts, observed); }
            @Override public void entry(int scan, Protocol.Entry entry) { found.add(entry); }
        }, consistency);
        return found;
    }

    /**
     * Rotations on the mounted filesystem: each write's key is read right after its acknowledgement, through an
     * independent mount when RELIVE_IT_PEER_ROOT names one, including writes into freshly activated spares.
     */
    @Test public void rotationsKeepEveryAcknowledgedWriteVisible() throws Exception {
        var small = new ReliveClientConfig(config.cfsRoot(), config.index(), config.shards(), config.metastore(), 12, 5000,
                SegmentFormat.MAX_PAYLOAD_BYTES, 64 * 1024, 30_000, 64L << 20, 256 * 1024, null, config.maintenance());
        String peer = System.getenv("RELIVE_IT_PEER_ROOT"), own = System.getenv("RELIVE_IT_CFS_ROOT");
        var readerRoot = peer == null || own == null ? config.cfsRoot()
                : Path.of(peer).resolve(Path.of(own).toRealPath().relativize(temporary.getRoot().toPath().toRealPath()));
        var readerConfig = new ReliveClientConfig(readerRoot, config.index(), config.shards(), config.metastore(), 12, 5000);
        try (var writer = ReliveClient.openExisting(small, store()); var reader = ReliveClient.open(readerConfig, store())) {
            int i = 0;
            for (; writer.stats().rotations() < 3; i++) {
                assertTrue("no rotation after " + i + " writes", i < 400);
                writer.write("a", new Protocol.Write(List.of(new Protocol.Mutation(key(i), 5, "ab".repeat(1000)))));
                assertEquals("row " + i, 1, read(reader, 9, new Protocol.Scan(key(i), true, key(i), true, false, 1)).size());
            }
            // Keys rise, so each sealed segment's published bounds hold a separate range: a point read keeps at most one.
            var reads = reader.stats().reads();
            assertTrue(reads.toString(), reads.get("candidate_sealed") <= reads.get("scans") && reads.get("candidate_sealed") < reads.get("layout_sealed"));
            assertEquals(i, read(reader, 9).size());
            assertEquals(0, writer.stats().rotationFailures());
        }
        try (var store = store()) {
            var layout = Layout.EMPTY;
            for (var event : store.events(shard, 0, store.head(shard).generation())) layout = layout.apply(event);
            assertTrue(layout.toString(), layout.segments().size() >= 4);
            assertTrue(layout.segments().stream().allMatch(Layout.Segment::sealed));
            var filled = layout.segments().stream().filter(segment -> !segment.empty())
                    .sorted(java.util.Comparator.comparingLong(Layout.Segment::sealedAt)).toList();
            for (int s = 0; s < filled.size(); s++) {
                assertNotNull(filled.get(s).lower());
                if (s > 0) assertTrue(filled.get(s - 1).upper().compareTo(filled.get(s).lower()) < 0);
            }
        }
    }

    /**
     * {@code same_mount: page_cache} applies only to writers on the reader's own superblock. A reader of a separately
     * mounted view ({@code nosharecache}: its own superblock and page cache) configured for the page cache still reads
     * other processes' tails exactly and uncached, and sees each write right after its acknowledgement; a reader of the
     * writer's own mount, once the writer counts as another process's, takes the page-cache path.
     */
    @Test public void pageCacheReadsApplyOnlyToTheReadersOwnSuperblock() throws Exception {
        org.junit.Assume.assumeTrue("cached sizes and exact reads need the native library", NativeIo.available());
        String peer = System.getenv("RELIVE_IT_PEER_ROOT"), own = System.getenv("RELIVE_IT_CFS_ROOT");
        org.junit.Assume.assumeTrue("Set RELIVE_IT_PEER_ROOT to a separately mounted view of RELIVE_IT_CFS_ROOT", peer != null && own != null);
        var pageCache = new ReliveClientConfig.Reads("adaptive", "page_cache", "process", 0, 60_000, 600_000, 900_000, 5_000);
        var peerRoot = Path.of(peer).resolve(Path.of(own).toRealPath().relativize(temporary.getRoot().toPath().toRealPath()));
        var storage = catalog.storageId().toString();
        assertNotEquals("the peer view has its own superblock", ReliveClient.mount(config.cfsRoot().resolve(storage)),
                ReliveClient.mount(peerRoot.resolve(storage)));
        try (var writer = client(); var reader = ReliveClient.open(withReads(peerRoot, pageCache), store())) {
            long direct = ProcessMetrics.tailDirectExact.sum();
            for (int i = 0; i < 10; i++) {
                writer.write("a", write(key(i), 5, "aa"));
                long sameMount = ProcessMetrics.tailSameMount.sum();
                assertEquals("row " + i, i + 1, read(reader, 9).size());
                assertEquals("no page-cache read through another superblock", sameMount, ProcessMetrics.tailSameMount.sum());
            }
            assertTrue(ProcessMetrics.tailDirectExact.sum() > direct);
        }
        // Control on shard b, whose segment no reader of this process has opened (the process shares segment views
        // among its clients): once its writer is unknown to the process, a reader of the writer's mount uses the page cache.
        try (var writer = client()) {
            writer.write("b", write(key(0), 5, "aa"));
            var b = new Shard(config.index(), "b");
            try (var observer = store()) {
                var layout = Layout.EMPTY;
                for (var event : observer.events(b, 0, observer.head(b).generation())) layout = layout.apply(event);
                for (var segment : layout.segments()) LocalSegments.forget(catalog.storageId(), segment.id());
            }
            try (var sameMountReader = ReliveClient.open(withReads(config.cfsRoot(), pageCache), store())) {
                long sameMount = ProcessMetrics.tailSameMount.sum();
                var found = new ArrayList<Protocol.Entry>();
                sameMountReader.stream("b", new Protocol.Read(9, List.of(ALL)), new ReliveClient.ReadSink() {
                    @Override public void begin(long ts, int scans) {}
                    @Override public void entry(int scan, Protocol.Entry entry) { found.add(entry); }
                });
                assertEquals(1, found.size());
                assertTrue("page-cache read on the writer's superblock", ProcessMetrics.tailSameMount.sum() > sameMount);
            }
        }
    }

    private ReliveClientConfig withReads(Path root, ReliveClientConfig.Reads reads) {
        return new ReliveClientConfig(root, config.index(), config.shards(), config.metastore(), config.publicationAttempts(),
                config.fileVisibilityTimeoutMillis(), config.maxRecordBytes(), config.segmentBytes(), config.prepareTimeoutMillis(),
                config.readCacheBytes(), config.readAheadBytes(), config.objectStore(), config.maintenance(), reads);
    }

    @Test public void ordinaryAppendsSendNoMetadataRequests() throws Exception {
        try (var writer = client(); var observer = store()) {
            writer.write("a", write(key(0), 1, "aa"));
            long waited = System.nanoTime();
            while (true) {
                var layout = Layout.EMPTY;
                for (var event : observer.events(shard, 0, observer.head(shard).generation())) layout = layout.apply(event);
                if (layout.segments().stream().anyMatch(Layout.Segment::ready)) break;
                assertTrue("the spare is registered", System.nanoTime() - waited < 30_000_000_000L);
                Thread.sleep(20);
            }
            long requests = writer.stats().databaseRequests();
            for (int i = 1; i <= 20; i++) writer.write("a", write(key(i), 2, "bb"));
            assertEquals(0, writer.stats().rotations());
            assertEquals("requests sent by ordinary appends", requests, writer.stats().databaseRequests());
        }
    }

    @Test public void independentClientsKeepEveryAcknowledgedWriteOnTheMountedFilesystem() throws Exception {
        int writers = 4, writes = 8;
        var start = new CountDownLatch(1);
        var pool = Executors.newFixedThreadPool(writers);
        try {
            var futures = new ArrayList<Future<?>>();
            for (int i = 0; i < writers; i++) {
                int base = i * 1000;
                futures.add(pool.submit(() -> {
                    try (var client = client()) {
                        if (!start.await(5, TimeUnit.SECONDS)) throw new IOException("Writer start timed out");
                        for (int w = 0; w < writes; w++) client.write("a", write(key(base + w), 8, "aa"));
                    }
                    return null;
                }));
            }
            start.countDown();
            for (var future : futures) future.get(120, TimeUnit.SECONDS);
            try (var reader = client()) { assertEquals(writers * writes, read(reader, 8).size()); }
        } finally {
            pool.shutdownNow();
            assertTrue(pool.awaitTermination(10, TimeUnit.SECONDS));
        }
    }

    private DynamoMetaStore store() throws IOException { return DynamoMetaStore.connect(config.metastore()); }

    private DynamoMetaStore intercepted(ExecutionInterceptor interceptor) {
        var db = config.metastore();
        var client = DynamoDbClient.builder().endpointOverride(db.endpoint()).region(Region.of(db.region()))
                .credentialsProvider(EnvironmentVariableCredentialsProvider.create()).httpClientBuilder(ApacheHttpClient.builder())
                .overrideConfiguration(b -> b.addExecutionInterceptor(interceptor).retryStrategy(r -> r.maxAttempts(1))
                        .apiCallTimeout(Duration.ofSeconds(2))).build();
        return new DynamoMetaStore(client, db.table(), db.namespace());
    }

    private ReliveClient client() throws IOException { return ReliveClient.openExisting(config, store()); }

    private static Protocol.Write write(String key, long ts, String value) {
        return new Protocol.Write(List.of(new Protocol.Mutation(key, ts, value)));
    }

    private static String key(int number) { return String.format(java.util.Locale.ROOT, "%08x", number); }

    private static List<Protocol.Entry> read(ReliveClient client, long ts, Protocol.Scan... scans) throws IOException {
        var list = scans.length == 0 ? List.of(ALL) : List.of(scans);
        var found = new ArrayList<Protocol.Entry>();
        client.stream("a", new Protocol.Read(ts, list), new ReliveClient.ReadSink() {
            @Override public void begin(long observed, int count) { assertEquals(ts, observed); }
            @Override public void entry(int scan, Protocol.Entry entry) { found.add(entry); }
        });
        return found;
    }

    /** Fails the first transaction around its execution, leaving its durable outcome to the store. */
    private static final class AppendTimeout implements ExecutionInterceptor {
        private final boolean afterCommit;
        private final AtomicBoolean fired = new AtomicBoolean();

        private AppendTimeout(boolean afterCommit) { this.afterCommit = afterCommit; }

        @Override public void beforeTransmission(Context.BeforeTransmission context, ExecutionAttributes attributes) {
            if (!afterCommit) timeout(context.request());
        }

        @Override public void afterExecution(Context.AfterExecution context, ExecutionAttributes attributes) {
            if (afterCommit) timeout(context.request());
        }

        private void timeout(software.amazon.awssdk.core.SdkRequest request) {
            if (request instanceof TransactWriteItemsRequest && fired.compareAndSet(false, true))
                throw ApiCallTimeoutException.create(100);
        }
    }
}
