package org.relive;

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.relive.MetaStore.IndexCatalog;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.GetItemResponse;
import software.amazon.awssdk.services.dynamodb.model.PutItemRequest;
import software.amazon.awssdk.services.dynamodb.model.PutItemResponse;
import software.amazon.awssdk.services.dynamodb.model.TransactWriteItemsResponse;

import java.io.IOException;
import java.lang.reflect.Proxy;
import java.net.URI;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.function.Consumer;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;

import static org.junit.Assert.*;

/** Raced and interrupted initializations leave one catalog and only its storage directory. */
public class InitializationTest {
    @Rule public TemporaryFolder temporary = new TemporaryFolder();

    private ReliveClientConfig config(List<String> shards) {
        var database = new ReliveClientConfig.Database("dynamodb", "unused", "ns", URI.create("http://127.0.0.1:1"), "us-east-1", null, null, null, 2000, 2);
        return new ReliveClientConfig(temporary.getRoot().toPath(), "demo", shards, database, 12, 500);
    }

    private Set<String> directories() throws IOException {
        try (var entries = Files.list(temporary.getRoot().toPath())) {
            return entries.map(path -> path.getFileName().toString()).collect(Collectors.toSet());
        }
    }

    /** Another initializer publishes its catalog, with its directory, just before this initializer's publication. */
    private MemoryMetaStore racedBy(List<String> shards) {
        return new MemoryMetaStore() {
            @Override public synchronized IndexCatalog initialize(IndexCatalog candidate) throws IOException {
                if (catalog(candidate.index()).isEmpty()) {
                    var winner = new IndexCatalog(candidate.index(), UUID.randomUUID(), shards);
                    Files.createDirectory(temporary.getRoot().toPath().resolve(winner.storageId().toString()));
                    super.initialize(winner);
                }
                return super.initialize(candidate);
            }
        };
    }

    @Test public void aLosingInitializerRemovesItsDirectory() throws IOException {
        var config = config(List.of("a", "b"));
        var store = racedBy(config.shards());
        var catalog = ReliveClient.initialize(config, store);
        assertEquals(store.catalog("demo").orElseThrow(), catalog);
        assertEquals(Set.of(catalog.storageId().toString()), directories());
        assertEquals(catalog, ReliveClient.initialize(config, store));
        assertEquals(Set.of(catalog.storageId().toString()), directories());
    }

    @Test public void aLosingInitializerWithOtherShardsFailsAndRemovesItsDirectory() throws IOException {
        var store = racedBy(List.of("a", "b"));
        var failure = assertThrows(IOException.class, () -> ReliveClient.initialize(config(List.of("a", "c")), store));
        assertTrue(failure.getMessage().contains("routing differs"));
        assertEquals(Set.of(store.catalog("demo").orElseThrow().storageId().toString()), directories());
    }

    @Test public void anUnknownOutcomeIsRetriedWithTheSameCandidate() throws IOException {
        for (boolean landed : new boolean[]{true, false}) {
            var candidates = new ArrayList<IndexCatalog>();
            var store = new MemoryMetaStore() {
                @Override public synchronized IndexCatalog initialize(IndexCatalog candidate) throws IOException {
                    candidates.add(candidate);
                    if (candidates.size() > 1) return super.initialize(candidate);
                    if (landed) super.initialize(candidate);
                    throw new UnknownOutcome("injected", null);
                }
            };
            var catalog = ReliveClient.initialize(config(List.of("a", "b")), store);
            assertEquals(List.of(catalog, catalog), candidates);
            assertEquals(store.catalog("demo").orElseThrow(), catalog);
            assertEquals(Set.of(catalog.storageId().toString()), directories());
            Files.delete(temporary.getRoot().toPath().resolve(catalog.storageId().toString()));
        }
    }

    @Test public void anOutcomeThatStaysUnknownKeepsTheDirectory() throws IOException {
        var candidates = new ArrayList<IndexCatalog>();
        var store = new MemoryMetaStore() {
            @Override public synchronized IndexCatalog initialize(IndexCatalog candidate) throws IOException {
                candidates.add(candidate);
                throw new UnknownOutcome("injected", null);
            }
        };
        assertThrows(MetaStore.UnknownOutcome.class, () -> ReliveClient.initialize(config(List.of("a")), store));
        assertEquals(ReliveClient.INITIALIZATION_ATTEMPTS, candidates.size());
        assertEquals(1, Set.copyOf(candidates).size());
        assertEquals(Set.of(candidates.get(0).storageId().toString()), directories());
    }
    @Test @SuppressWarnings("unchecked") public void publishedCatalogsCarryTheirIdentityAndShards() throws Exception {
        var published = new HashMap<String, AttributeValue>();
        var client = (DynamoDbClient) Proxy.newProxyInstance(DynamoDbClient.class.getClassLoader(),
                new Class<?>[]{DynamoDbClient.class}, (proxy, method, args) -> {
                    switch (method.getName()) {
                        case "getItem" -> { return GetItemResponse.builder().item(published).build(); }
                        case "transactWriteItems" -> { return TransactWriteItemsResponse.builder().build(); }
                        case "putItem" -> {
                            var builder = PutItemRequest.builder();
                            ((Consumer<PutItemRequest.Builder>) args[0]).accept(builder);
                            published.putAll(builder.build().item());
                            return PutItemResponse.builder().build();
                        }
                        case "close" -> { return null; }
                        default -> throw new AssertionError("Unexpected SDK operation: " + method.getName());
                    }
                });
        try (var store = new DynamoMetaStore(client, "table", "namespace")) {
            var candidate = new IndexCatalog("demo", UUID.randomUUID(), List.of("a"));
            assertEquals(candidate, store.initialize(candidate));
            assertEquals(candidate.storageId().toString(), published.get("storage_id").s());
            assertEquals(List.of("a"), published.get("shards").l().stream().map(AttributeValue::s).toList());
            assertEquals(candidate, store.catalog("demo").orElseThrow());
        }
    }

}
