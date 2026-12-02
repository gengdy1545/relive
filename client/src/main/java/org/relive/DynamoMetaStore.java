package org.relive;

import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.AwsSessionCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.exception.SdkException;
import software.amazon.awssdk.core.SdkBytes;
import software.amazon.awssdk.core.interceptor.Context;
import software.amazon.awssdk.core.interceptor.ExecutionAttributes;
import software.amazon.awssdk.core.interceptor.ExecutionInterceptor;
import software.amazon.awssdk.http.apache.ApacheHttpClient;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.*;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.LongAdder;

/** The DynamoDB adapter uses strongly consistent reads on the base table. */
final class DynamoMetaStore implements MetaStore {
    private static final String ABSENT = "attribute_not_exists(pk)";
    private static final int INITIALIZATION_BATCH = 100, CATALOG_SHARD_BYTES = 256 * 1024;
    private final DynamoDbClient client;
    private final String table, namespace;
    private final LongAdder requests;
    private final Object location;
    private final java.util.concurrent.ConcurrentHashMap<String, IndexCatalog> catalogs = new java.util.concurrent.ConcurrentHashMap<>();

    DynamoMetaStore(DynamoDbClient client, String table, String namespace) {
        this(client, table, namespace, null);
    }

    private DynamoMetaStore(DynamoDbClient client, String table, String namespace, LongAdder requests) {
        this(client, table, namespace, requests, null);
    }

    private DynamoMetaStore(DynamoDbClient client, String table, String namespace, LongAdder requests, Object location) {
        this.client = client;
        this.table = table;
        this.namespace = namespace;
        this.requests = requests;
        this.location = location;
    }

    /** Stores connected with equal settings (endpoint, region, table, namespace) read the same items. */
    @Override public Object location() {
        return location == null ? this : location;
    }

    static DynamoMetaStore connect(ReliveClientConfig.Database config) throws IOException {
        var timeout = Duration.ofMillis(config.requestTimeoutMillis());
        var requests = new LongAdder();
        var builder = DynamoDbClient.builder().region(Region.of(config.region()))
                .overrideConfiguration(b -> b.apiCallAttemptTimeout(timeout)
                        .apiCallTimeout(timeout.multipliedBy(config.retries() + 1L))
                        .retryStrategy(r -> r.maxAttempts(config.retries() + 1))
                        .addExecutionInterceptor(new ExecutionInterceptor() {
                            @Override public void beforeTransmission(Context.BeforeTransmission context, ExecutionAttributes attributes) {
                                requests.increment();
                                operation(attributes).attempts.increment();
                            }

                            @Override public void beforeExecution(Context.BeforeExecution context, ExecutionAttributes attributes) {
                                operation(attributes).calls.increment();
                                attributes.putAttribute(STARTED, System.nanoTime());
                            }

                            // Asks for the capacity each request consumed, so a run can report it next to its estimate.
                            @Override public software.amazon.awssdk.core.SdkRequest modifyRequest(Context.ModifyRequest context,
                                                                                                  ExecutionAttributes attributes) {
                                return withConsumedCapacity(context.request());
                            }

                            @Override public void afterTransmission(Context.AfterTransmission context, ExecutionAttributes attributes) {
                                context.httpResponse().firstMatchingHeader("Content-Length").ifPresent(length -> {
                                    try { operation(attributes).responseBytes.add(Long.parseLong(length)); }
                                    catch (NumberFormatException ignored) { /* not counted */ }
                                });
                            }

                            @Override public void afterExecution(Context.AfterExecution context, ExecutionAttributes attributes) {
                                var operation = operation(attributes);
                                consumed(context.response(), operation);
                                Long started = attributes.getAttribute(STARTED);
                                if (started != null) operation.latency.record(System.nanoTime() - started);
                            }

                            @Override public void onExecutionFailure(Context.FailedExecution context, ExecutionAttributes attributes) {
                                operation(attributes).failures.increment();
                            }
                        }))
                .httpClientBuilder(ApacheHttpClient.builder().connectionTimeout(timeout).socketTimeout(timeout)
                        .connectionAcquisitionTimeout(timeout));
        if (config.endpoint() != null) builder.endpointOverride(config.endpoint());
        if (config.accessKeyEnv() != null) {
            String access = credential(config.accessKeyEnv());
            String secret = credential(config.secretKeyEnv());
            builder.credentialsProvider(StaticCredentialsProvider.create(config.sessionTokenEnv() == null
                    ? AwsBasicCredentials.create(access, secret)
                    : AwsSessionCredentials.create(access, secret, credential(config.sessionTokenEnv()))));
        }
        return new DynamoMetaStore(builder.build(), config.table(), config.namespace(), requests,
                java.util.List.of(String.valueOf(config.endpoint()), config.region(), config.table(), config.namespace()));
    }

    private static final software.amazon.awssdk.core.interceptor.ExecutionAttribute<Long> STARTED =
            new software.amazon.awssdk.core.interceptor.ExecutionAttribute<>("relive-started");

    private static MetaMetrics.Operation operation(ExecutionAttributes attributes) {
        var name = attributes.getAttribute(software.amazon.awssdk.core.interceptor.SdkExecutionAttribute.OPERATION_NAME);
        return MetaMetrics.operation(name == null ? "unknown" : name);
    }

    private static software.amazon.awssdk.core.SdkRequest withConsumedCapacity(software.amazon.awssdk.core.SdkRequest request) {
        var total = ReturnConsumedCapacity.TOTAL;
        if (request instanceof GetItemRequest r) return r.toBuilder().returnConsumedCapacity(total).build();
        if (request instanceof PutItemRequest r) return r.toBuilder().returnConsumedCapacity(total).build();
        if (request instanceof UpdateItemRequest r) return r.toBuilder().returnConsumedCapacity(total).build();
        if (request instanceof DeleteItemRequest r) return r.toBuilder().returnConsumedCapacity(total).build();
        if (request instanceof QueryRequest r) return r.toBuilder().returnConsumedCapacity(total).build();
        if (request instanceof TransactWriteItemsRequest r) return r.toBuilder().returnConsumedCapacity(total).build();
        if (request instanceof BatchWriteItemRequest r) return r.toBuilder().returnConsumedCapacity(total).build();
        return request;
    }

    private static void consumed(software.amazon.awssdk.core.SdkResponse response, MetaMetrics.Operation operation) {
        List<ConsumedCapacity> capacities;
        if (response instanceof GetItemResponse r) capacities = r.consumedCapacity() == null ? List.of() : List.of(r.consumedCapacity());
        else if (response instanceof PutItemResponse r) capacities = r.consumedCapacity() == null ? List.of() : List.of(r.consumedCapacity());
        else if (response instanceof UpdateItemResponse r) capacities = r.consumedCapacity() == null ? List.of() : List.of(r.consumedCapacity());
        else if (response instanceof DeleteItemResponse r) capacities = r.consumedCapacity() == null ? List.of() : List.of(r.consumedCapacity());
        else if (response instanceof QueryResponse r) capacities = r.consumedCapacity() == null ? List.of() : List.of(r.consumedCapacity());
        else if (response instanceof TransactWriteItemsResponse r) capacities = r.hasConsumedCapacity() ? r.consumedCapacity() : List.of();
        else if (response instanceof BatchWriteItemResponse r) capacities = r.hasConsumedCapacity() ? r.consumedCapacity() : List.of();
        else capacities = List.of();
        for (var capacity : capacities) {
            operation.reported.increment();
            if (capacity.readCapacityUnits() != null) operation.readUnits.add(capacity.readCapacityUnits());
            if (capacity.writeCapacityUnits() != null) operation.writeUnits.add(capacity.writeCapacityUnits());
            if (capacity.capacityUnits() != null) operation.totalUnits.add(capacity.capacityUnits());
        }
    }

    private static String credential(String name) throws IOException {
        String value = System.getenv(name);
        if (value == null || value.isBlank()) throw new IOException("Missing credential in " + name);
        return value;
    }

    void ensureTable(long timeoutMillis) throws IOException {
        long start = System.nanoTime();
        var schema = List.of(
                KeySchemaElement.builder().attributeName("pk").keyType(KeyType.HASH).build(),
                KeySchemaElement.builder().attributeName("sk").keyType(KeyType.RANGE).build());
        var attributes = Set.of(
                AttributeDefinition.builder().attributeName("pk").attributeType(ScalarAttributeType.S).build(),
                AttributeDefinition.builder().attributeName("sk").attributeType(ScalarAttributeType.S).build());
        boolean creationRequested = false;
        try {
            do {
                try {
                    var description = client.describeTable(r -> r.tableName(table)).table();
                    if (!Set.copyOf(description.keySchema()).equals(Set.copyOf(schema))
                            || !description.attributeDefinitions().containsAll(attributes))
                        throw new IOException("Unexpected metadata table key schema: " + table);
                    if (description.tableStatus() == TableStatus.ACTIVE) return;
                } catch (ResourceNotFoundException missing) {
                    if (!creationRequested) {
                        try {
                            client.createTable(r -> r.tableName(table).keySchema(schema)
                                    .attributeDefinitions(attributes).billingMode(BillingMode.PAY_PER_REQUEST));
                        } catch (ResourceInUseException concurrentCreate) {
                            // Another initializer is creating the same table.
                        }
                        creationRequested = true;
                    }
                }
                pause(100);
            } while (System.nanoTime() - start < TimeUnit.MILLISECONDS.toNanos(timeoutMillis));
        } catch (SdkException error) {
            throw new IOException("Cannot initialize metadata table " + table, error);
        }
        throw new IOException("Metadata table did not become active: " + table);
    }

    @Override public Optional<IndexCatalog> catalog(String index) throws IOException {
        MetaStore.identifier(index);
        var item = get(catalogKey(index));
        if (item.isEmpty()) return Optional.empty();
        if (!item.containsKey("format") || !Integer.toString(FORMAT).equals(item.get("format").n()))
            throw new IOException("Index " + index + " uses an unsupported storage format; create a new index");
        try {
            var catalog = new IndexCatalog(index, uuid(item, "storage_id"),
                    item.get("shards").l().stream().map(AttributeValue::s).toList());
            var previous = catalogs.putIfAbsent(index, catalog);
            if (previous != null && !previous.equals(catalog)) throw new IOException("Published index catalog changed: " + index);
            return Optional.of(catalog);
        } catch (RuntimeException invalid) {
            throw invalidMetadata(invalid);
        }
    }

    @Override public IndexCatalog initialize(IndexCatalog candidate) throws IOException {
        var existing = catalog(candidate.index());
        if (existing.isPresent()) return existing.get();
        // Leave room below DynamoDB's item limit for the catalog's keys and identity.
        if (candidate.shards().stream().mapToLong(id -> id.length() + 3L).sum() > CATALOG_SHARD_BYTES)
            throw new IllegalArgumentException("Encoded shard routing exceeds 256 KiB");
        var item = new HashMap<>(catalogKey(candidate.index()));
        item.put("storage_id", string(candidate.storageId().toString()));
        item.put("shards", AttributeValue.builder().l(candidate.shards().stream().map(DynamoMetaStore::string).toList()).build());
        item.put("format", number(FORMAT));
        try {
            for (int first = 0; first < candidate.shards().size(); first += INITIALIZATION_BATCH) {
                var writes = new ArrayList<TransactWriteItem>();
                for (String id : candidate.shards().subList(first,
                        Math.min(first + INITIALIZATION_BATCH, candidate.shards().size()))) {
                    writes.add(TransactWriteItem.builder().update(update -> update.tableName(table)
                            .key(headKey(new Shard(candidate.index(), id)))
                            .updateExpression("SET #g = if_not_exists(#g, :zero), #c = if_not_exists(#c, :zero)")
                            .conditionExpression("attribute_not_exists(#g) OR #g = :zero")
                            .expressionAttributeNames(Map.of("#g", "generation", "#c", "checkpoint"))
                            .expressionAttributeValues(Map.of(":zero", number(0)))).build());
                }
                client.transactWriteItems(r -> r.transactItems(writes));
            }
            // Only this publication makes the prepared shard heads accessible to clients.
            client.putItem(r -> r.tableName(table).item(item).conditionExpression(ABSENT));
            catalogs.put(candidate.index(), candidate);
            return candidate;
        } catch (SdkException error) {
            boolean absent = false;
            try {
                var published = catalog(candidate.index());
                if (published.isPresent()) return published.get();
                absent = true;
            } catch (IOException readFailure) {
                error.addSuppressed(readFailure);
            }
            if (absent && error instanceof TransactionCanceledException cancelled
                    && cancelled.cancellationReasons().stream().anyMatch(reason -> "ConditionalCheckFailed".equals(reason.code())))
                throw new IOException("Missing index catalog with nonempty or invalid shard metadata", error);
            throw new UnknownOutcome("Index initialization outcome unavailable; retry initialization", error);
        }
    }

    @Override public void bind(String index, String binding) throws IOException {
        MetaStore.identifier(index);
        if (binding == null || binding.isBlank() || binding.length() > 4096)
            throw new IllegalArgumentException("A binding requires 1..4096 characters");
        try {
            client.updateItem(r -> r.tableName(table).key(catalogKey(index)).updateExpression("SET #b = :b")
                    .conditionExpression("attribute_exists(pk) AND (attribute_not_exists(#b) OR #b = :b)")
                    .expressionAttributeNames(Map.of("#b", "binding"))
                    .expressionAttributeValues(Map.of(":b", string(binding))));
        } catch (ConditionalCheckFailedException conflict) {
            throw new BindingConflict("Index " + index + " is bound to another input");
        } catch (SdkException error) {
            throw new IOException("Cannot bind index " + index, error);
        }
    }

    @Override public ShardHead head(Shard shard) throws IOException {
        requireShard(shard);
        var item = get(headKey(shard));
        if (item.isEmpty()) throw new IOException("Missing metadata for shard " + shard);
        try {
            long checkpoint = integer(item, "checkpoint");
            return new ShardHead(shard, integer(item, "generation"), checkpoint,
                    checkpoint == 0 ? null : uuid(item, "checkpoint_id"));
        } catch (RuntimeException invalid) {
            throw invalidMetadata(invalid);
        }
    }

    @Override public List<LayoutEvent> events(Shard shard, long afterGeneration, long throughGeneration) throws IOException {
        requireShard(shard);
        if (afterGeneration < 0 || afterGeneration > throughGeneration)
            throw new IllegalArgumentException("Invalid layout event interval");
        if (afterGeneration == throughGeneration) return List.of();
        var result = new ArrayList<LayoutEvent>();
        try {
            var pages = client.queryPaginator(r -> r.tableName(table).consistentRead(true)
                    .keyConditionExpression("pk = :shard AND sk BETWEEN :first AND :last")
                    .expressionAttributeValues(Map.of(":shard", string(partition(shard)),
                            ":first", string(eventKey(afterGeneration + 1)), ":last", string(eventKey(throughGeneration)))));
            long seen = afterGeneration;
            for (var item : pages.items()) {
                long generation = integer(item, "generation");
                if (generation != ++seen || !eventKey(generation).equals(item.get("sk").s()))
                    throw new MissingEvents("Noncontiguous layout history for " + shard);
                result.add(decodeEvent(item));
            }
            if (seen != throughGeneration) throw new MissingEvents("Missing layout events for " + shard);
            return List.copyOf(result);
        } catch (SdkException error) {
            throw new IOException("Cannot read layout events for " + shard, error);
        } catch (RuntimeException invalid) {
            throw invalidMetadata(invalid);
        }
    }

    private LayoutEvent decodeEvent(Map<String, AttributeValue> item) {
        var event = LayoutEvent.decode(item.get("body").s());
        if (!event.id().toString().equals(item.get("id").s())) throw new IllegalArgumentException("Event identity differs");
        return event;
    }

    @Override public Layout checkpoint(ShardHead head) throws IOException {
        var shard = head.shard();
        requireShard(shard);
        if (head.checkpoint() == 0) throw new IllegalArgumentException("The head names no checkpoint");
        var lines = new ArrayList<String>();
        String prefix = checkpointPrefix(head.checkpoint(), head.checkpointId());
        try {
            var pages = client.queryPaginator(r -> r.tableName(table).consistentRead(true)
                    .keyConditionExpression("pk = :shard AND begins_with(sk, :prefix)")
                    .expressionAttributeValues(Map.of(":shard", string(partition(shard)), ":prefix", string(prefix))));
            int page = 0, expected = -1;
            for (var item : pages.items()) {
                if (!checkpointKey(prefix, page).equals(item.get("sk").s()))
                    throw new IOException("Noncontiguous checkpoint pages for " + shard);
                if (page == 0) expected = Math.toIntExact(integer(item, "pages"));
                lines.addAll(List.of(item.get("body").s().split("\n", -1)));
                page++;
            }
            if (page == 0 || page != expected) throw new IOException("Incomplete checkpoint " + head.checkpoint() + " for " + shard);
            var layout = Layout.fromLines(lines);
            if (layout.generation() != head.checkpoint()) throw new IOException("Checkpoint identity differs for " + shard);
            return layout;
        } catch (SdkException error) {
            throw new IOException("Cannot read checkpoint " + head.checkpoint() + " for " + shard, error);
        } catch (RuntimeException invalid) {
            throw invalidMetadata(invalid);
        }
    }

    private static final int CHECKPOINT_PAGE_BYTES = 256 * 1024;

    @Override public void writeCheckpoint(Shard shard, Layout layout) throws IOException {
        requireShard(shard);
        if (layout.generation() < 1) return;
        var pages = new ArrayList<String>();
        var page = new StringBuilder();
        for (String line : layout.lines()) {
            if (line.indexOf('\n') >= 0) throw new IllegalArgumentException("Checkpoint line contains a newline");
            if (page.length() + line.length() + 1 > CHECKPOINT_PAGE_BYTES && !page.isEmpty()) {
                pages.add(page.toString());
                page.setLength(0);
            }
            if (!page.isEmpty()) page.append('\n');
            page.append(line);
        }
        pages.add(page.toString());
        if (pages.size() > 9999) throw new IOException("Layout checkpoint exceeds 9999 pages");
        // Pages of one writer are never overwritten, so a reader of a named checkpoint sees only its own pages.
        var id = UUID.randomUUID();
        String prefix = checkpointPrefix(layout.generation(), id);
        try {
            for (int i = 0; i < pages.size(); i++) {
                var item = new HashMap<>(key(partition(shard), checkpointKey(prefix, i)));
                item.put("body", string(pages.get(i)));
                if (i == 0) item.put("pages", number(pages.size()));
                client.putItem(r -> r.tableName(table).item(item).conditionExpression(ABSENT));
            }
            client.updateItem(r -> r.tableName(table).key(headKey(shard)).updateExpression("SET #c = :g, #i = :id")
                    .conditionExpression("attribute_exists(pk) AND #c < :g AND #n >= :g")
                    .expressionAttributeNames(Map.of("#c", "checkpoint", "#n", "generation", "#i", "checkpoint_id"))
                    .expressionAttributeValues(Map.of(":g", number(layout.generation()), ":id", string(id.toString()))));
        } catch (ConditionalCheckFailedException superseded) {
            // A newer checkpoint is already named; these pages stay unreferenced.
        } catch (SdkException error) {
            throw new IOException("Cannot write checkpoint for " + shard, error);
        }
    }

    @Override public OptionalLong append(Shard shard, long expected, LayoutEvent event, Lease guard) throws IOException {
        if (expected < 0 || expected == Long.MAX_VALUE) throw new IOException("Invalid layout generation");
        requireShard(shard);
        long next = expected + 1;
        var item = new HashMap<>(key(partition(shard), eventKey(next)));
        item.put("generation", number(next));
        item.put("id", string(event.id().toString()));
        item.put("body", string(event.encode()));
        var marker = new HashMap<>(markerKey(shard, event.id()));
        marker.put("generation", number(next));
        var writes = new ArrayList<TransactWriteItem>();
        writes.add(TransactWriteItem.builder().update(update -> update.tableName(table).key(headKey(shard))
                .conditionExpression("#g = :expected").updateExpression("SET #g = :next")
                .expressionAttributeNames(Map.of("#g", "generation"))
                .expressionAttributeValues(Map.of(":expected", number(expected), ":next", number(next)))).build());
        writes.add(insert(item));
        writes.add(insert(marker));
        if (guard != null) writes.add(TransactWriteItem.builder().conditionCheck(check -> check.tableName(table)
                .key(maintenanceKey(shard)).conditionExpression("#o = :owner AND #t = :token")
                .expressionAttributeNames(Map.of("#o", "owner", "#t", "token"))
                .expressionAttributeValues(Map.of(":owner", string(guard.owner()), ":token", number(guard.token())))).build());
        try {
            client.transactWriteItems(r -> r.transactItems(writes));
            return OptionalLong.of(next);
        } catch (SdkException error) {
            // The marker decides first: an earlier attempt of this event may have landed, even after a timeout.
            try {
                var found = find(shard, event.id());
                if (found.isPresent()) return found;
            } catch (IOException readFailure) {
                error.addSuppressed(readFailure);
                throw new IOException("Layout append outcome unavailable for " + shard, error);
            }
            if (error instanceof TransactionCanceledException cancelled) {
                var reasons = cancelled.cancellationReasons();
                if (guard != null && reasons.size() > 3 && "ConditionalCheckFailed".equals(reasons.get(3).code()))
                    throw new LeaseLost("Maintenance lease of " + shard + " was superseded");
                if (reasons.stream().anyMatch(reason -> "TransactionConflict".equals(reason.code()))
                        || !reasons.isEmpty() && "ConditionalCheckFailed".equals(reasons.get(0).code()))
                    return OptionalLong.empty();
            }
            if (error instanceof TransactionConflictException) return OptionalLong.empty();
            throw new IOException("Layout append outcome unavailable for " + shard, error);
        }
    }

    @Override public OptionalLong find(Shard shard, UUID eventId) throws IOException {
        requireShard(shard);
        var item = get(markerKey(shard, eventId));
        if (item.isEmpty()) return OptionalLong.empty();
        try {
            return OptionalLong.of(integer(item, "generation"));
        } catch (RuntimeException invalid) {
            throw invalidMetadata(invalid);
        }
    }

    @Override public Optional<Lease> acquire(Shard shard, String owner, long durationMillis) throws IOException {
        requireShard(shard);
        long now = System.currentTimeMillis();
        try {
            var response = client.updateItem(r -> r.tableName(table).key(maintenanceKey(shard))
                    .updateExpression("SET #o = :owner, #e = :expires ADD #t :one")
                    .conditionExpression("attribute_not_exists(#o) OR #e <= :now OR #o = :owner")
                    .expressionAttributeNames(Map.of("#o", "owner", "#e", "expires_at", "#t", "token"))
                    .expressionAttributeValues(Map.of(":owner", string(owner), ":now", number(now),
                            ":expires", number(now + durationMillis), ":one", number(1)))
                    .returnValues(ReturnValue.ALL_NEW));
            return Optional.of(new Lease(shard, owner, integer(response.attributes(), "token")));
        } catch (ConditionalCheckFailedException held) {
            return Optional.empty();
        } catch (SdkException error) {
            throw new IOException("Cannot acquire maintenance lease for " + shard, error);
        }
    }

    @Override public boolean renew(Lease lease, long durationMillis) throws IOException {
        try {
            client.updateItem(r -> r.tableName(table).key(maintenanceKey(lease.shard()))
                    .updateExpression("SET #e = :expires").conditionExpression("#o = :owner AND #t = :token AND #e > :now")
                    .expressionAttributeNames(Map.of("#o", "owner", "#e", "expires_at", "#t", "token"))
                    .expressionAttributeValues(Map.of(":owner", string(lease.owner()), ":token", number(lease.token()),
                            ":now", number(System.currentTimeMillis()),
                            ":expires", number(System.currentTimeMillis() + durationMillis))));
            return true;
        } catch (ConditionalCheckFailedException lost) {
            return false;
        } catch (SdkException error) {
            throw new IOException("Cannot renew maintenance lease for " + lease.shard(), error);
        }
    }

    @Override public void release(Lease lease) throws IOException {
        try {
            client.updateItem(r -> r.tableName(table).key(maintenanceKey(lease.shard()))
                    .updateExpression("SET #e = :zero").conditionExpression("#o = :owner AND #t = :token")
                    .expressionAttributeNames(Map.of("#o", "owner", "#e", "expires_at", "#t", "token"))
                    .expressionAttributeValues(Map.of(":owner", string(lease.owner()), ":token", number(lease.token()),
                            ":zero", number(0))));
        } catch (ConditionalCheckFailedException superseded) {
            // Another maintainer already owns the shard.
        } catch (SdkException error) {
            throw new IOException("Cannot release maintenance lease for " + lease.shard(), error);
        }
    }

    @Override public Retirement retire(Shard shard, Retirement retirement) throws IOException {
        requireShard(shard);
        var item = new HashMap<>(key(partition(shard), retirementKey(retirement.generation())));
        item.put("generation", number(retirement.generation()));
        item.put("id", string(retirement.event().toString()));
        item.put("files", AttributeValue.builder().l(retirement.files().stream().map(DynamoMetaStore::string).toList()).build());
        item.put("confirmed_at", number(retirement.confirmedAt()));
        item.put("backfilled", AttributeValue.builder().bool(retirement.backfilled()).build());
        try {
            client.putItem(r -> r.tableName(table).item(item).conditionExpression(ABSENT));
            return retirement;
        } catch (ConditionalCheckFailedException exists) {
            var stored = get(key(partition(shard), retirementKey(retirement.generation())));
            if (stored.isEmpty()) throw new IOException("Retirement record vanished for " + shard);
            var existing = decodeRetirement(stored);
            if (!existing.event().equals(retirement.event()))
                throw new IOException("Retirement at generation " + retirement.generation() + " names another event");
            return existing;
        } catch (SdkException error) {
            throw new IOException("Cannot record retirement for " + shard, error);
        } catch (RuntimeException invalid) {
            throw invalidMetadata(invalid);
        }
    }

    @Override public List<Retirement> retirements(Shard shard) throws IOException {
        requireShard(shard);
        var result = new ArrayList<Retirement>();
        try {
            var pages = client.queryPaginator(r -> r.tableName(table).consistentRead(true)
                    .keyConditionExpression("pk = :shard AND begins_with(sk, :prefix)")
                    .expressionAttributeValues(Map.of(":shard", string(partition(shard)), ":prefix", string("retired#"))));
            for (var item : pages.items()) result.add(decodeRetirement(item));
            return List.copyOf(result);
        } catch (SdkException error) {
            throw new IOException("Cannot read retirements for " + shard, error);
        } catch (RuntimeException invalid) {
            throw invalidMetadata(invalid);
        }
    }

    @Override public Map<String, Long> census(Shard shard) throws IOException {
        requireShard(shard);
        long events = 0, markers = 0, retirements = 0, pages = 0;
        var checkpoints = new java.util.HashSet<String>();
        try {
            var results = client.queryPaginator(r -> r.tableName(table).consistentRead(true)
                    .keyConditionExpression("pk = :shard").projectionExpression("sk")
                    .expressionAttributeValues(Map.of(":shard", string(partition(shard)))));
            for (var item : results.items()) {
                String sk = item.get("sk").s();
                if (sk.startsWith("event#")) events++;
                else if (sk.startsWith("id#")) markers++;
                else if (sk.startsWith("retired#")) retirements++;
                else if (sk.startsWith("checkpoint#")) {
                    pages++;
                    checkpoints.add(sk.substring(0, sk.lastIndexOf('#')));
                }
            }
        } catch (SdkException error) {
            throw new IOException("Cannot count metadata items for " + shard, error);
        }
        var out = new java.util.LinkedHashMap<String, Long>();
        out.put("events", events);
        out.put("markers", markers);
        out.put("retirements", retirements);
        out.put("checkpoints", (long) checkpoints.size());
        out.put("checkpoint_pages", pages);
        return out;
    }

    private static Retirement decodeRetirement(Map<String, AttributeValue> item) {
        return new Retirement(integer(item, "generation"), uuid(item, "id"),
                item.get("files").l().stream().map(AttributeValue::s).toList(), integer(item, "confirmed_at"),
                item.containsKey("backfilled") && Boolean.TRUE.equals(item.get("backfilled").bool()));
    }

    static void pause(long millis) throws IOException {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IOException("Interrupted while waiting for publication", interrupted);
        }
    }

    private TransactWriteItem insert(Map<String, AttributeValue> item) {
        return TransactWriteItem.builder().put(p -> p.tableName(table).item(item).conditionExpression(ABSENT)).build();
    }

    private Map<String, AttributeValue> get(Map<String, AttributeValue> key) throws IOException {
        try {
            return client.getItem(r -> r.tableName(table).key(key).consistentRead(true)).item();
        } catch (SdkException error) {
            throw new IOException("Cannot read metadata from table " + table, error);
        }
    }

    private void requireShard(Shard shard) throws IOException {
        var known = catalogs.get(shard.index());
        if (known == null) known = catalog(shard.index()).orElseThrow(() ->
                new IOException("Missing index catalog: " + shard.index()));
        if (java.util.Collections.binarySearch(known.shards(), shard.id()) < 0)
            throw new IOException("Shard is not in the published catalog: " + shard);
    }

    private Map<String, AttributeValue> catalogKey(String index) { return key(namespace + "#" + index, "catalog"); }
    private String partition(Shard shard) { return namespace + "#" + shard.index() + "#" + shard.id(); }
    private Map<String, AttributeValue> headKey(Shard shard) { return key(partition(shard), "head"); }
    private Map<String, AttributeValue> maintenanceKey(Shard shard) { return key(partition(shard), "maintenance"); }
    private static String retirementKey(long generation) { return String.format(Locale.ROOT, "retired#%019d", generation); }
    private static String eventKey(long generation) { return String.format(Locale.ROOT, "event#%019d", generation); }
    private static String checkpointPrefix(long generation, UUID id) {
        return String.format(Locale.ROOT, "checkpoint#%019d#%s#", generation, id);
    }
    private static String checkpointKey(String prefix, int page) { return prefix + String.format(Locale.ROOT, "%04d", page); }
    private Map<String, AttributeValue> markerKey(Shard shard, UUID event) { return key(partition(shard), "id#" + event); }
    private static Map<String, AttributeValue> key(String pk, String sk) { return Map.of("pk", string(pk), "sk", string(sk)); }
    private static AttributeValue string(String value) { return AttributeValue.builder().s(value).build(); }
    private static AttributeValue number(long value) { return AttributeValue.builder().n(Long.toString(value)).build(); }
    private static long integer(Map<String, AttributeValue> item, String field) { return Long.parseLong(item.get(field).n()); }
    private static UUID uuid(Map<String, AttributeValue> item, String field) { return UUID.fromString(item.get(field).s()); }
    private static IOException invalidMetadata(RuntimeException error) { return new IOException("Invalid DynamoDB metadata item", error); }

    @Override public long requestCount() { return requests == null ? -1 : requests.sum(); }
    @Override public void close() { client.close(); }
}
