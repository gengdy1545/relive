package org.relive;

import org.junit.Test;
import software.amazon.awssdk.core.exception.ApiCallTimeoutException;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.*;

import java.io.IOException;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.UUID;
import java.util.function.Consumer;

import static org.junit.Assert.*;

/** How an append's failure is classified; the protocol against a real endpoint is in ReliveClientIT. */
public class DynamoMetaStoreTest {
    private static final MetaStore.Shard SHARD = new MetaStore.Shard("index", "a");
    private static final LayoutEvent EVENT = new LayoutEvent.Ready(UUID.randomUUID(), UUID.randomUUID(), "x", 1);
    private static final MetaStore.Lease LEASE = new MetaStore.Lease(SHARD, "owner", 3);

    private static TransactionCanceledException cancelled(String... codes) {
        var reasons = new ArrayList<CancellationReason>();
        for (String code : codes) reasons.add(CancellationReason.builder().code(code).build());
        return TransactionCanceledException.builder().cancellationReasons(reasons).build();
    }

    @Test public void anEarlierLandingIsFoundByItsMarker() throws Exception {
        // The transaction fails because the marker exists: a delayed earlier attempt already appended the event.
        var fixture = new Fixture(cancelled("ConditionalCheckFailed", "None", "ConditionalCheckFailed"), 7);
        try (var store = fixture.store()) {
            assertEquals(OptionalLong.of(7), store.append(SHARD, 9, EVENT, null));
        }
        var timedOut = new Fixture(ApiCallTimeoutException.create(10), 4);
        try (var store = timedOut.store()) {
            assertEquals(OptionalLong.of(4), store.append(SHARD, 3, EVENT, null));
        }
    }

    @Test public void failuresWithoutAMarkerAreClassified() throws Exception {
        try (var store = new Fixture(cancelled("ConditionalCheckFailed", "None", "None"), -1).store()) {
            assertEquals(OptionalLong.empty(), store.append(SHARD, 0, EVENT, null));
        }
        try (var store = new Fixture(cancelled("None", "None", "None", "ConditionalCheckFailed"), -1).store()) {
            assertThrows(MetaStore.LeaseLost.class, () -> store.append(SHARD, 0, EVENT, LEASE));
        }
        try (var store = new Fixture(cancelled("ConditionalCheckFailed", "None", "None", "ConditionalCheckFailed"), -1).store()) {
            assertThrows(MetaStore.LeaseLost.class, () -> store.append(SHARD, 0, EVENT, LEASE));
        }
        try (var store = new Fixture(ApiCallTimeoutException.create(10), -1).store()) {
            var failure = assertThrows(IOException.class, () -> store.append(SHARD, 0, EVENT, null));
            assertTrue(failure.getMessage().contains("outcome unavailable"));
        }
    }

    @Test public void eachAppendWritesTheHeadEventAndMarkerTogether() throws Exception {
        var fixture = new Fixture(null, -1);
        try (var store = fixture.store()) {
            assertEquals(OptionalLong.of(1), store.append(SHARD, 0, EVENT, LEASE));
        }
        var items = fixture.transaction.transactItems();
        assertEquals(4, items.size());
        assertEquals("generation", items.get(0).update().expressionAttributeNames().get("#g"));
        assertEquals("event#0000000000000000001", items.get(1).put().item().get("sk").s());
        assertEquals("id#" + EVENT.id(), items.get(2).put().item().get("sk").s());
        assertEquals("attribute_not_exists(pk)", items.get(2).put().conditionExpression());
        assertEquals("maintenance", items.get(3).conditionCheck().key().get("sk").s());
    }

    private static final class Fixture {
        final RuntimeException failure;
        final long marker;
        TransactWriteItemsRequest transaction;

        Fixture(RuntimeException failure, long marker) {
            this.failure = failure;
            this.marker = marker;
        }

        @SuppressWarnings("unchecked")
        DynamoMetaStore store() {
            var client = (DynamoDbClient) Proxy.newProxyInstance(DynamoDbClient.class.getClassLoader(),
                    new Class<?>[]{DynamoDbClient.class}, (proxy, method, args) -> {
                        switch (method.getName()) {
                            case "transactWriteItems" -> {
                                var request = TransactWriteItemsRequest.builder();
                                ((Consumer<TransactWriteItemsRequest.Builder>) args[0]).accept(request);
                                transaction = request.build();
                                if (failure != null) throw failure;
                                return TransactWriteItemsResponse.builder().build();
                            }
                            case "getItem" -> {
                                var builder = GetItemRequest.builder();
                                ((Consumer<GetItemRequest.Builder>) args[0]).accept(builder);
                                var request = builder.build();
                                assertTrue("Outcome resolution requires a strong read", request.consistentRead());
                                String key = request.key().get("sk").s();
                                if (key.equals("catalog")) return GetItemResponse.builder().item(Map.of(
                                        "storage_id", AttributeValue.builder().s(UUID.randomUUID().toString()).build(),
                                        "format", AttributeValue.builder().n(Integer.toString(MetaStore.FORMAT)).build(),
                                        "shards", AttributeValue.builder().l(AttributeValue.builder().s("a").build()).build())).build();
                                if (key.equals("id#" + EVENT.id()) && marker > 0) return GetItemResponse.builder().item(Map.of(
                                        "generation", AttributeValue.builder().n(Long.toString(marker)).build())).build();
                                return GetItemResponse.builder().item(Map.of()).build();
                            }
                            case "close" -> { return null; }
                            default -> throw new AssertionError("Unexpected SDK operation: " + method.getName());
                        }
                    });
            return new DynamoMetaStore(client, "table", "namespace");
        }
    }
}
