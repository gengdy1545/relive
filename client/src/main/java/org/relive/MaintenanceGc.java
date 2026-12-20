package org.relive;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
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
            catch (IOException unavailable) { /* Retain evidence of the unfinished cleanup. */ }
        }
    }
}
