package org.relive;

import java.io.IOException;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.List;
import java.util.UUID;

/**
 * A worker reserves each output ID before creating it. A later lease holder can distinguish
 * abandoned attempts from published files even if the invocation response or commit ACK was lost.
 * Never infer ownership from a listing of a storage directory shared by multiple shards.
 */
final class MaintenanceGc {
    private MaintenanceGc() {}

    private static Path journal(Path directory, String shard) {
        return directory.resolve(".maintenance-" + shard);
    }

    private static Path ticket(Path journal, long token, UUID job, int level, UUID id) {
        return journal.resolve("pending." + token + "." + job + "." + level + "." + id);
    }

    static void register(Path directory, MaintenanceDispatch.Work work, UUID id) throws IOException {
        var journal = journal(directory, work.shard());
        Files.createDirectories(journal);
        Files.createFile(ticket(journal, work.token(), work.job(), work.flush() ? 0 : 1, id));
    }

    static void confirm(Path directory, MetaStore.Lease lease, UUID job, List<Layout.Run> outputs) {
        var journal = journal(directory, lease.shard().id());
        for (var run : outputs) {
            try { Files.deleteIfExists(ticket(journal, lease.token(), job, run.level(), run.id())); }
            catch (IOException unavailable) { /* The collector checks published IDs before removing tickets. */ }
        }
    }

    record Counts(long retired, long abandoned, long protectedAttempts) {}

    // Require continuous history. A truncated log is safe for readers but cannot prove a pending ID never landed.
    static Counts collect(Path directory, UUID storage, MetaStore metadata, ObjectStore objects, MetaStore.Lease lease,
                          Layout current, long now, long grace, long skew, MaintenanceDispatch.Guard guard)
            throws IOException {
        var shard = lease.shard();
        var journal = journal(directory, shard.id());
        var events = metadata.events(shard, 0, current.generation());
        if (events.size() != current.generation()) throw new IOException("Incomplete history for collection");
        var published = new HashSet<UUID>();
        for (var event : events) {
            if (event instanceof LayoutEvent.Flush f) f.outputs().forEach(run -> published.add(run.id()));
            if (event instanceof LayoutEvent.Lower l) l.outputs().forEach(run -> published.add(run.id()));
        }
        var live = new HashSet<UUID>();
        current.segments().forEach(s -> live.add(s.id()));
        current.level0().forEach(r -> live.add(r.id()));
        current.level1().forEach(r -> live.add(r.id()));
        Files.createDirectories(journal);
        long retired = 0, abandoned = 0, young = 0;
        for (var record : metadata.retirements(shard)) {
            if (record.generation() > current.generation() || now - record.confirmedAt() < grace) continue;
            var done = journal.resolve("collected." + record.generation() + "." + record.event());
            if (Files.exists(done, LinkOption.NOFOLLOW_LINKS)) continue;
            var event = events.get(Math.toIntExact(record.generation() - 1));
            if (!record.equals(MetaStore.Retirement.of(record.generation(), event, record.confirmedAt(), record.backfilled())))
                throw new IOException("Retirement differs from the committed event");
            for (var file : record.files()) {
                int split = file.indexOf(':');
                var id = UUID.fromString(file.substring(split + 1));
                if (live.contains(id)) throw new IOException("Cannot collect a referenced file");
                guard.check();
                remove(directory, storage, objects, file.substring(0, split), id);
                retired++;
            }
            // An ambiguous failure before this marker is safe: deletes are idempotent.
            try { Files.createFile(done); }
            catch (FileAlreadyExistsException collected) { /* A concurrent retry completed. */ }
        }
        // Longer than a standard Lambda invocation. An old-token job can no longer publish, even after a timeout.
        long minimumAge = Math.max(grace, 3_600_000L + skew);
        try (var files = Files.newDirectoryStream(journal, "pending.*")) {
            for (var path : files) {
                var fields = path.getFileName().toString().split("[.]");
                if (fields.length != 5 || !Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS)) continue;
                long token = Long.parseLong(fields[1]);
                var job = UUID.fromString(fields[2]);
                int level = Integer.parseInt(fields[3]);
                var id = UUID.fromString(fields[4]);
                if ((level != 0 && level != 1) || token < 1 || !path.equals(ticket(journal, token, job, level, id)))
                    throw new IOException("Unrecognized worker ticket");
                if (token >= lease.token() || now - Files.getLastModifiedTime(path).toMillis() < minimumAge) {
                    young++;
                    continue;
                }
                guard.check();
                if (!published.contains(id) && !live.contains(id)) {
                    remove(directory, storage, objects, "l" + level, id);
                    abandoned++;
                }
                Files.deleteIfExists(path);
            }
        }
        return new Counts(retired, abandoned, young);
    }

    private static void remove(Path directory, UUID storage, ObjectStore objects, String kind, UUID id) throws IOException {
        switch (kind) {
            case "segment" -> Files.deleteIfExists(SegmentWriter.path(directory, id));
            case "l0" -> Files.deleteIfExists(directory.resolve(id + ".sst"));
            case "l1" -> {
                if (objects == null) throw new IOException("Cannot collect L1 without object storage");
                objects.delete(ReliveClient.objectName(storage, id));
            }
            default -> throw new IOException("Unrecognized file type");
        }
    }
}
