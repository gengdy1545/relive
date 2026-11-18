package org.relive;

import java.util.List;
import java.util.UUID;
import org.junit.Test;
import static org.junit.Assert.*;

public class BloomProbeTest {
    @org.junit.Rule public org.junit.rules.TemporaryFolder temporary = new org.junit.rules.TemporaryFolder();

    @Test public void candidateKeysAreCheckedAgainstAllHistoryBeforeCountingFalsePositives() throws Exception {
        var directory = temporary.newFolder().toPath();
        var rows = List.of(new SortedRun.Row("01", 20, null), new SortedRun.Row("01", 10, "aa"),
                new SortedRun.Row("0100", 0, ""), new SortedRun.Row("02", 0, "bb"), new SortedRun.Row("03", 0, "cc"));
        var iterator = rows.iterator();
        var descriptor = SortedRun.write(directory.resolve(UUID.randomUUID() + ".sst"),
                () -> iterator.hasNext() ? iterator.next() : null, rows.size(), 0);
        var result = BloomProbe.inspect(directory, descriptor, 100);
        assertEquals(5L, result.get("stored_rows_checked"));
        assertEquals(3, result.get("proposed_keys"));
        assertEquals(1, result.get("actual_key_collisions_removed"));
        assertEquals(2, result.get("absent_keys"));
        var copy = BloomRewriteProbe.copy(directory.resolve(descriptor.name()), descriptor,
                directory.resolve(UUID.randomUUID() + ".sst"));
        assertEquals(result.get("absent_keys"), BloomProbe.inspect(directory, copy, 100).get("absent_keys"));
    }
}
