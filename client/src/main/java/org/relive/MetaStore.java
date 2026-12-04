package org.relive;

import java.io.IOException;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.UUID;

/**
 * Strongly consistent metadata of an index: its catalog, and per shard an append-only layout event log
 * with checkpoints and a maintenance lease. Clients and maintainers coordinate only through it.
 */
public interface MetaStore extends AutoCloseable {
    /** Index-wide maximum age of a complete layout, measured from its authoritative observation, in milliseconds. */
    long LAYOUT_MAX_AGE_MS = 5000;

    /**
     * Confirmed READY registrations wait this long before activation. With monotonic clock rates within +/-1000 ppm,
     * 5200 / 1.001 - 5000 / 0.999 > 189 ms separates the shortest writer wait from the longest reader cache lifetime.
     * Host suspend is outside this bound. These settings are fixed for the index implementation, not configurable.
     */
    long READY_WAIT_MS = 5200;

    /**
     * A landed event. {@code direct} means this call's conditional transaction succeeded; a marker-confirmed result
     * establishes the event's generation but says nothing about the head when this call began.
     */
    record AppendResult(long generation, boolean direct) {
        public AppendResult {
            if (generation < 1) throw new IllegalArgumentException("Invalid appended generation");
        }
    }

    record IndexCatalog(String index, UUID storageId, List<String> shards) {
        public IndexCatalog {
            identifier(index);
            if (storageId == null) throw new IllegalArgumentException("Missing storage identity");
            shards = routing(shards);
        }
    }

    record Shard(String index, String id) {
        public Shard {
            identifier(index);
            identifier(id);
        }
    }

    /**
     * The layout generation is the number of events. {@code checkpoint} names the newest complete snapshot,
     * by generation and by the identity of the writer whose pages hold it; generation 0 has no snapshot.
     */
    record ShardHead(Shard shard, long generation, long checkpoint, UUID checkpointId) {
        public ShardHead {
            if (shard == null || generation < 0 || checkpoint < 0 || checkpoint > generation || (checkpoint > 0) != (checkpointId != null))
                throw new IllegalArgumentException("Invalid shard head");
        }
    }

    /**
     * The files a landed flush or lower replaced, as {@code segment:ID}, {@code l0:ID} or {@code l1:ID}.
     * {@code confirmedAt} is wall-clock time on the recorder's clock that is no earlier than the landing: it is taken
     * after the publication returned, or after a head read that included the event. {@code backfilled} records were
     * written by a planner for an event whose publisher left none.
     */
    record Retirement(long generation, UUID event, List<String> files, long confirmedAt, boolean backfilled) {
        public Retirement {
            if (generation < 1 || event == null || files == null || files.isEmpty() || confirmedAt <= 0)
                throw new IllegalArgumentException("Invalid retirement");
            files = List.copyOf(files);
            for (var file : files)
                if (!file.matches("(segment|l0|l1):[0-9a-f-]{36}")) throw new IllegalArgumentException("Invalid retired file " + file);
        }

        /** The retirement of an event at {@code generation}, or null when it replaces no file. */
        static Retirement of(long generation, LayoutEvent event, long confirmedAt, boolean backfilled) {
            var files = new java.util.ArrayList<String>();
            if (event instanceof LayoutEvent.Flush flush) flush.segments().forEach(id -> files.add("segment:" + id));
            else if (event instanceof LayoutEvent.Lower lower) {
                lower.level0().forEach(id -> files.add("l0:" + id));
                lower.level1().forEach(id -> files.add("l1:" + id));
            }
            return files.isEmpty() ? null : new Retirement(generation, event.id(), files, confirmedAt, backfilled);
        }
    }

    /** One maintainer's claim on a shard; publication is rejected once its token is superseded. */
    record Lease(Shard shard, String owner, long token) {}

    /** The catalog already names a different binding. */
    final class BindingConflict extends IOException {
        BindingConflict(String message) { super(message); }
    }

    /**
     * Stores with equal locations hold the same metadata, so their layouts can be shared; by default only this store
     * itself has its location.
     */
    default Object location() { return this; }

    /** Some events of a requested interval are not in the log: never written, or removed after a checkpoint. */
    final class MissingEvents extends IOException {
        MissingEvents(String message) { super(message); }
    }

    /** A guarded publication lost its maintenance lease. */
    final class LeaseLost extends IOException {
        LeaseLost(String message) { super(message); }
    }

    /** A request may or may not have taken effect; repeating it with the same arguments is safe. */
    final class UnknownOutcome extends IOException {
        UnknownOutcome(String message, Throwable cause) { super(message, cause); }
    }

    /** Connects to the configured DynamoDB-compatible metadata service. */
    static MetaStore connect(ReliveClientConfig.Database config) throws IOException {
        return DynamoMetaStore.connect(config);
    }

    Optional<IndexCatalog> catalog(String index) throws IOException;

    /**
     * Publishes routing after every declared head exists, or returns the existing catalog. Throws
     * {@link UnknownOutcome} when it cannot tell whether the candidate was published.
     */
    IndexCatalog initialize(IndexCatalog candidate) throws IOException;

    /** Records the index's identity once; a later call must name the same one. */
    void bind(String index, String binding) throws IOException;

    ShardHead head(Shard shard) throws IOException;

    /** The gap-free, ascending events in (afterGeneration, throughGeneration]; {@link MissingEvents} when some are absent. */
    List<LayoutEvent> events(Shard shard, long afterGeneration, long throughGeneration) throws IOException;

    /** The snapshot that {@code head} names; requires {@code head.checkpoint() > 0}. */
    Layout checkpoint(ShardHead head) throws IOException;

    /** Writes a layout's pages under a new identity, then names them in the head unless a newer checkpoint exists. */
    void writeCheckpoint(Shard shard, Layout layout) throws IOException;

    /**
     * Appends one event as generation {@code expected + 1}, atomically with the head and with a marker of the
     * event's id, so an event is in the log at most once however often it is retried. Returns the event's generation
     * and whether this call directly committed it, or empty when the head moved without it. A result found by its marker
     * is never direct, even if this call might have committed it. A non-null guard makes the append
     * conditional on that lease; losing it throws {@link LeaseLost}. An unknown outcome throws {@link IOException}.
     */
    Optional<AppendResult> append(Shard shard, long expected, LayoutEvent event, Lease guard) throws IOException;

    /** The generation at which an event was appended, or empty. */
    OptionalLong find(Shard shard, UUID eventId) throws IOException;

    /** Takes the shard's maintenance lease if it is free or expired. */
    Optional<Lease> acquire(Shard shard, String owner, long durationMillis) throws IOException;

    /** Extends a held lease; false when it was superseded or released. */
    boolean renew(Lease lease, long durationMillis) throws IOException;

    void release(Lease lease) throws IOException;

    /** Stores a retirement unless one of its generation exists; returns the stored one. */
    default Retirement retire(Shard shard, Retirement retirement) throws IOException {
        throw new IOException("This metadata store keeps no retirements");
    }

    /** The shard's retirements in generation order. */
    default List<Retirement> retirements(Shard shard) throws IOException { return List.of(); }

    /**
     * The shard's metadata items by kind: {@code events}, {@code markers}, {@code retirements}, {@code checkpoints}
     * (distinct checkpoints, current or not) and {@code checkpoint_pages}.
     */
    default java.util.Map<String, Long> census(Shard shard) throws IOException { return java.util.Map.of(); }

    /** Wire requests since opening the adapter, or -1 when the adapter cannot count them. */
    default long requestCount() { return -1; }

    @Override void close();

    static void identifier(String value) {
        if (value == null || !value.matches("[A-Za-z0-9_.-]{1,100}"))
            throw new IllegalArgumentException("Invalid metadata identifier");
    }

    static List<String> routing(List<String> shards) {
        if (shards == null || shards.isEmpty())
            throw new IllegalArgumentException("An index requires explicit shards");
        shards.forEach(MetaStore::identifier);
        var sorted = shards.stream().sorted().distinct().toList();
        if (sorted.size() != shards.size()) throw new IllegalArgumentException("Duplicate shard ID");
        return sorted;
    }
}
