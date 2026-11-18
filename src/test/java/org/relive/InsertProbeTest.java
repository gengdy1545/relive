package org.relive;

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import java.util.LinkedHashMap;
import java.util.List;
import static org.junit.Assert.*;
import static org.relive.TestStores.writeAndWait;

public class InsertProbeTest {
    @Rule public TemporaryFolder temporary = new TemporaryFolder();

    @Test public void verifiesInterleavedRowsAfterAcknowledgementsAndNormalDrain() throws Exception {
        try (var store = TestStores.open(temporary.newFolder().toPath())) {
            var report = new LinkedHashMap<String, Object>();
            InsertProbe.run(store, 12, 2, report);
            assertEquals(12, report.get("successful_mutations"));
            var stats = (IndexStore.Stats) report.get("after_normal_drain");
            assertFalse(stats.backgroundCompacting());
            assertEquals(0, stats.compactionEligibleBytes());
            assertEquals(1, stats.levelZeroRuns());
        }
    }

    @Test public void rejectsSameCountWrongValues() throws Exception {
        assertEquals("1a0000000002", InsertProbe.key(2));
        assertEquals("0000000000000002", InsertProbe.value(2));
        try (var store = TestStores.open(temporary.newFolder().toPath())) {
            writeAndWait(store, new Protocol.Write(List.of(new Protocol.Mutation(InsertProbe.key(0), 0, "ff"))));
            assertThrows(AssertionError.class, () -> InsertProbe.verify(store, 1, 1));
        }
    }
}
