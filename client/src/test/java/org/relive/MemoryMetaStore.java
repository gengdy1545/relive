package org.relive;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.UUID;

/** In-process metadata with the same contract as the DynamoDB adapter, plus injectable publication faults. */
class MemoryMetaStore implements MetaStore {
    private static final class State {
        long generation, checkpoint, token, expires;
        UUID checkpointId;
        String owner;
        final List<LayoutEvent> events = new ArrayList<>();
        final Map<UUID, Long> markers = new HashMap<>();
        final Map<UUID, Layout> checkpoints = new HashMap<>();
        final java.util.TreeMap<Long, Retirement> retirements = new java.util.TreeMap<>();
        /** Events at or below this generation were removed, as after a checkpoint. */
        long removedThrough;
    }

    /** What a fault does before the append takes effect or after it is durable. */
    enum Fault { NONE, UNKNOWN_NOT_APPLIED, UNKNOWN_APPLIED, CONTENTION }

    private final Map<String, IndexCatalog> catalogs = new HashMap<>();
    private final Map<String, String> bindings = new HashMap<>();
    private final Map<Shard, State> shards = new HashMap<>();
    private final List<Fault> faults = new ArrayList<>();
    private final Map<Class<?>, List<Fault>> typedFaults = new HashMap<>();
    private final Map<Class<?>, Long> delays = new java.util.concurrent.ConcurrentHashMap<>();
    private long now = 1_000_000;
    long appends, heads;
    /** Runs inside an append before it takes effect, so a test can land other events first. */
    volatile java.util.function.BiConsumer<Shard, LayoutEvent> beforeAppend;

    /** Clients opened while this is set read through it as though in another process: they share no layouts. */
    volatile Object location = this;

    MemoryMetaStore() {}

    @Override public Object location() { return location; }

    /** Faults apply to the next appends, in order. */
    synchronized void inject(Fault... next) { faults.addAll(List.of(next)); }

    /** Faults apply to the next appends of one event type, before the untyped ones. */
    synchronized void inject(Class<? extends LayoutEvent> type, Fault... next) {
        typedFaults.computeIfAbsent(type, ignored -> new ArrayList<>()).addAll(List.of(next));
    }

    /** Appends of one event type take this long before they are attempted, as a slow metadata service would. */
    void delay(Class<? extends LayoutEvent> type, long millis) { delays.put(type, millis); }

    /** Lands an event at the head without faults, as another participant's publication would. */
    synchronized long land(Shard shard, LayoutEvent event) {
        var state = state(shard);
        state.events.add(event);
        state.generation++;
        state.markers.put(event.id(), state.generation);
        return state.generation;
    }
    synchronized void advance(long millis) { now += millis; }
    synchronized long generation(Shard shard) { return state(shard).generation; }

    private State state(Shard shard) {
        var state = shards.get(shard);
        if (state == null) throw new IllegalStateException("Unknown shard " + shard);
        return state;
    }

    @Override public synchronized Optional<IndexCatalog> catalog(String index) { return Optional.ofNullable(catalogs.get(index)); }

    @Override public synchronized IndexCatalog initialize(IndexCatalog candidate) throws IOException {
        var existing = catalogs.get(candidate.index());
        if (existing != null) return existing;
        for (var id : candidate.shards()) shards.putIfAbsent(new Shard(candidate.index(), id), new State());
        catalogs.put(candidate.index(), candidate);
        return candidate;
    }

    @Override public synchronized void bind(String index, String binding) throws IOException {
        var previous = bindings.putIfAbsent(index, binding);
        if (previous != null && !previous.equals(binding)) throw new BindingConflict("bound to another input");
    }

    @Override public synchronized ShardHead head(Shard shard) {
        heads++;
        var state = state(shard);
        return new ShardHead(shard, state.generation, state.checkpoint, state.checkpointId);
    }

    @Override public synchronized List<LayoutEvent> events(Shard shard, long after, long through) throws IOException {
        var state = state(shard);
        if (after < state.removedThrough && through > after) throw new MissingEvents("Missing layout events for " + shard);
        return List.copyOf(state.events.subList(Math.toIntExact(after), Math.toIntExact(through)));
    }

    /** Removes the events through {@code generation}; readers further behind must load a checkpoint. */
    synchronized void removeEvents(Shard shard, long generation) { state(shard).removedThrough = generation; }

    /** Retirements are rejected while this is set, as when the publisher stopped after publishing. */
    volatile boolean refuseRetirements;

    @Override public synchronized Retirement retire(Shard shard, Retirement retirement) throws IOException {
        if (refuseRetirements) throw new IOException("injected retirement failure");
        var state = state(shard);
        var existing = state.retirements.putIfAbsent(retirement.generation(), retirement);
        if (existing == null) return retirement;
        if (!existing.event().equals(retirement.event())) throw new IOException("Retirement names another event");
        return existing;
    }

    @Override public synchronized List<Retirement> retirements(Shard shard) {
        return List.copyOf(state(shard).retirements.values());
    }

    @Override public synchronized Map<String, Long> census(Shard shard) {
        var state = state(shard);
        var out = new java.util.LinkedHashMap<String, Long>();
        out.put("events", state.generation - state.removedThrough);
        out.put("markers", (long) state.markers.size());
        out.put("retirements", (long) state.retirements.size());
        out.put("checkpoints", (long) state.checkpoints.size());
        out.put("checkpoint_pages", (long) state.checkpoints.size());
        return out;
    }

    @Override public synchronized Layout checkpoint(ShardHead head) throws IOException {
        var layout = state(head.shard()).checkpoints.get(head.checkpointId());
        if (layout == null || layout.generation() != head.checkpoint()) throw new IOException("Missing checkpoint " + head.checkpoint());
        return Layout.fromLines(layout.lines());
    }

    @Override public synchronized void writeCheckpoint(Shard shard, Layout layout) {
        var state = state(shard);
        var id = UUID.randomUUID();
        state.checkpoints.put(id, layout);
        if (layout.generation() > state.checkpoint && layout.generation() <= state.generation) {
            state.checkpoint = layout.generation();
            state.checkpointId = id;
        }
    }

    @Override public Optional<AppendResult> append(Shard shard, long expected, LayoutEvent event, Lease guard) throws IOException {
        long delay = delays.getOrDefault(event.getClass(), 0L);
        if (delay > 0) {
            try { Thread.sleep(delay); }
            catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new IOException("interrupted", interrupted);
            }
        }
        return appendNow(shard, expected, event, guard);
    }

    private synchronized Optional<AppendResult> appendNow(Shard shard, long expected, LayoutEvent event, Lease guard) throws IOException {
        appends++;
        var hook = beforeAppend;
        if (hook != null) hook.accept(shard, event);
        var state = state(shard);
        var typed = typedFaults.get(event.getClass());
        var fault = typed != null && !typed.isEmpty() ? typed.remove(0) : faults.isEmpty() ? Fault.NONE : faults.remove(0);
        if (fault == Fault.UNKNOWN_NOT_APPLIED) throw new IOException("injected unknown outcome");
        var landed = state.markers.get(event.id());
        if (landed != null) return Optional.of(new AppendResult(landed, false));
        if (fault == Fault.CONTENTION || state.generation != expected) return Optional.empty();
        if (guard != null && !(guard.owner().equals(state.owner) && guard.token() == state.token))
            throw new LeaseLost("lease lost");
        state.events.add(event);
        state.generation = expected + 1;
        state.markers.put(event.id(), state.generation);
        if (fault == Fault.UNKNOWN_APPLIED) throw new IOException("injected unknown outcome");
        return Optional.of(new AppendResult(expected + 1, true));
    }

    @Override public synchronized OptionalLong find(Shard shard, UUID eventId) {
        var landed = state(shard).markers.get(eventId);
        return landed == null ? OptionalLong.empty() : OptionalLong.of(landed);
    }

    @Override public synchronized Optional<Lease> acquire(Shard shard, String owner, long durationMillis) {
        var state = state(shard);
        if (state.owner != null && state.expires > now && !state.owner.equals(owner)) return Optional.empty();
        state.owner = owner;
        state.expires = now + durationMillis;
        return Optional.of(new Lease(shard, owner, ++state.token));
    }

    @Override public synchronized boolean renew(Lease lease, long durationMillis) {
        var state = state(lease.shard());
        if (!lease.owner().equals(state.owner) || lease.token() != state.token || state.expires <= now) return false;
        state.expires = now + durationMillis;
        return true;
    }

    @Override public synchronized void release(Lease lease) {
        var state = state(lease.shard());
        if (lease.owner().equals(state.owner) && lease.token() == state.token) state.expires = 0;
    }

    @Override public void close() {}
}
