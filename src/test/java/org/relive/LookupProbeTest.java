package org.relive;

import org.junit.Test;
import java.util.List;
import static org.junit.Assert.*;

public class LookupProbeTest {
    @org.junit.Rule public org.junit.rules.TemporaryFolder temporary = new org.junit.rules.TemporaryFolder();

    @Test public void completeProbeCrossesHttpBoundary() throws Exception {
        var directory = temporary.newFolder().toPath();
        try (var server = TestStores.server(directory.resolve("store"), 0)) {
            LookupProbe.main(new String[]{server.address().toString(), "256",
                    directory.resolve("report.json").toString(), "3"});
        }
    }

    @Test public void handCheckedHistoryAndSameCountWrongValue() {
        assertEquals("0000000000000000".repeat(8), LookupProbe.expected(0, 1, 5).get(0).value());
        assertEquals("000000000000000a".repeat(8), LookupProbe.expected(0, 1, 15).get(0).value());
        assertTrue(LookupProbe.expected(0, 1, 25).isEmpty());
        assertEquals("000000000000001e".repeat(8), LookupProbe.expected(0, 1, 35).get(0).value());
        assertTrue(LookupProbe.expected(7, 8, 35).isEmpty());
        var wrong = new TestStores.Results(15, List.of(LookupProbe.expected(0, 1, 5)));
        assertThrows(AssertionError.class, () -> PublicationProbe.check(wrong, 15, List.of(LookupProbe.expected(0, 1, 15))));
    }
}
