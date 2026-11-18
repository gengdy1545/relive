package org.relive;

import org.junit.Test;
import java.util.List;
import static org.junit.Assert.assertThrows;

public class PublicationProbeTest {
    @Test public void independentCheckRejectsWrongKeysValuesVersionsAndMissingResults() {
        var rows = List.of(new Protocol.Entry("01", 10, "aa"));
        var expected = List.of(rows, rows);
        PublicationProbe.check(new TestStores.Results(15, expected), 15, expected);
        assertThrows(AssertionError.class, () -> PublicationProbe.check(new TestStores.Results(15, List.of(rows, List.of())), 15, expected));
        assertThrows(AssertionError.class, () -> PublicationProbe.check(new TestStores.Results(10, expected), 15, expected));
        for (var wrong : List.of(new Protocol.Entry("02", 10, "aa"), new Protocol.Entry("01", 9, "aa"), new Protocol.Entry("01", 10, "bb")))
            assertThrows(AssertionError.class, () -> PublicationProbe.check(new TestStores.Results(15, List.of(List.of(wrong), rows)), 15, expected));
    }
}
