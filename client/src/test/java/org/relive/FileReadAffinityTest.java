package org.relive;

import java.util.Collections;
import java.util.List;
import java.util.Random;
import org.junit.Test;

import static org.junit.Assert.*;

public class FileReadAffinityTest {
    private static final Protocol.Scan POINT = new Protocol.Scan("01", true, "01", true, false, 1);

    private static Protocol.Read group(int size) {
        return new Protocol.Read(1, Collections.nCopies(size, POINT));
    }

    @Test public void rejectsInvalidPlacementAndMixedGroupsBeforeChangingCounts() {
        var router = new FileReadAffinity();
        assertEquals(3, router.assign(group(7), 3));
        var range = new Protocol.Scan("01", true, "02", true, false, 1);
        var mixed = new Protocol.Read(1, List.of(POINT, range));
        assertThrows(IllegalArgumentException.class, () -> router.assign(mixed, 3));
        assertThrows(IllegalArgumentException.class, () -> router.assign(group(1), 4));
        assertEquals(3, router.assign(group(1), 3));
        assertEquals(0, router.assign(group(1), 3));
        assertEquals(1, router.assign(group(32), 3));
    }

    @Test public void preservesWholeGroupsAtTheMeasuredEightPointThreshold() {
        var router = new FileReadAffinity();
        var random = new Random(4207);
        long[] totals = new long[4];
        for (int i = 0; i < 10000; i++) {
            int n = 1 + random.nextInt(32), home = i < 5000 ? 0 : random.nextInt(4);
            int least = 0;
            for (int j = 1; j < totals.length; j++) if (totals[j] < totals[least]) least = j;
            int expected = totals[home] + n <= totals[least] + 8 ? home : least;
            assertEquals(expected, router.assign(group(n), home));
            totals[expected] += n;
            for (long total : totals) assertTrue(total <= totals[least] + 32);
        }
    }
}
