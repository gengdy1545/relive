package org.relive;

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.relive.Protocol.*;
import java.io.IOException;
import java.nio.file.Files;
import java.util.List;
import static org.junit.Assert.*;
import static org.relive.IndexStoreTest.*;
import static org.relive.TestStores.collect;
import static org.relive.TestStores.writeAndWait;

public class FileSelectionTest {
    @Rule public TemporaryFolder temporary = new TemporaryFolder();

    @Test public void irrelevantFilesAreNotOpenedButAffectedQueriesFailClosed() throws Exception {
        var path = temporary.newFolder().toPath();
        try (var store = TestStores.open(path)) {
            writeAndWait(store, write(put("1001", 10, "aa"))); store.flush();
            writeAndWait(store, write(put("10ff", 20, "bb"), put("2001", 20, "cc"))); store.flush();
        }
        var descriptor = TestStores.layout(path).runs().get(1);
        var file = path.resolve(descriptor.name()); var held = path.resolve("held");
        Files.move(file, held);
        try (var store = TestStores.open(path)) {
            assertEquals(List.of(new Entry("1001", 10, "aa")), collect(store, read(20, point("1001"))).scans().get(0));
            assertTrue(collect(store, read(20, new Scan("30", true, "40", false, false, 0))).scans().get(0).isEmpty());
            assertThrows(IOException.class, () -> collect(store, read(20, all())));
        } finally { Files.move(held, file); }
    }

    @Test public void boundsIncludeTombstonesOldVersionsAndEncodedNamespaces() throws Exception {
        var path = temporary.newFolder().toPath();
        var primary = new Scan("10", true, "20", false, false, 0);
        var secondary = new Scan("20", true, "30", false, false, 0);
        try (var store = TestStores.open(path)) {
            writeAndWait(store, write(put("1001", 10, "aa"), put("1010", 10, "bb"), put("20ff", 10, "cc"))); store.flush();
            writeAndWait(store, write(delete("1001", 20), put("1080", 20, "dd"))); store.flush();
            var runs = TestStores.layout(path).runs();
            assertEquals(new Layout.Bounds("1001", "20ff"), runs.get(0).bounds());
            assertEquals(new Layout.Bounds("1001", "1080"), runs.get(1).bounds());
            for (boolean compact : List.of(false, true)) {
                if (compact) store.compact();
                assertEquals(List.of(new Entry("1001", 10, "aa"), new Entry("1010", 10, "bb")),
                        collect(store, read(10, primary)).scans().get(0));
                assertTrue(collect(store, read(20, point("1001"))).scans().get(0).isEmpty());
                assertEquals(List.of(new Entry("20ff", 10, "cc")), collect(store, read(20, secondary)).scans().get(0));
                for (boolean reverse : List.of(false, true)) for (boolean inclusive : List.of(false, true)) {
                    var scan = new Scan("1010", inclusive, "1080", inclusive, reverse, 0);
                    var expected = !inclusive ? List.of() : reverse
                            ? List.of(new Entry("1080", 20, "dd"), new Entry("1010", 10, "bb"))
                            : List.of(new Entry("1010", 10, "bb"), new Entry("1080", 20, "dd"));
                    assertEquals(expected, collect(store, read(20, scan)).scans().get(0));
                }
            }
        }
        try (var reopened = TestStores.open(path)) {
            assertEquals(List.of(new Entry("1001", 10, "aa")), collect(reopened, read(15, point("1001"))).scans().get(0));
        }
    }

    @Test public void intervalPruningIsConservativeAtEveryBoundary() {
        var bounds = new Layout.Bounds("10", "80");
        for (String from : List.of("01", "10", "40", "80", "ff"))
            for (String to : List.of("01", "10", "40", "80", "ff"))
                for (boolean fromInclusive : List.of(false, true)) for (boolean toInclusive : List.of(false, true)) {
                    if (from.compareTo(to) > 0) continue;
                    for (int value = 0x10; value <= 0x80; value++) {
                        String key = String.format("%02x", value);
                        boolean inside = (key.compareTo(from) > 0 || key.equals(from) && fromInclusive)
                                && (key.compareTo(to) < 0 || key.equals(to) && toInclusive);
                        if (inside) assertTrue(bounds.overlaps(from, fromInclusive, to, toInclusive));
                    }
                }
        assertFalse(bounds.overlaps("80", false, null, false));
        assertFalse(bounds.overlaps(null, false, "10", false));
        assertTrue(bounds.overlaps(null, false, null, false));
        assertThrows(IllegalArgumentException.class, () -> new Layout.Bounds("80", "10"));
        assertThrows(IllegalArgumentException.class, () -> new Layout.Run("00000000-0000-0000-0000-000000000000.sst", 0, 1, null));
    }

    @Test public void levelOneFilesMustNotOverlapEvenAtOneLogicalKey() {
        var a = new Layout.Run("00000000-0000-0000-0000-000000000001.sst", 1, 1, new Layout.Bounds("01", "10"));
        var b = new Layout.Run("00000000-0000-0000-0000-000000000002.sst", 1, 1, new Layout.Bounds("10", "20"));
        var c = new Layout.Run("00000000-0000-0000-0000-000000000003.sst", 1, 1, new Layout.Bounds("11", "20"));
        assertThrows(IllegalArgumentException.class, () -> new Layout(1, 8, 0, 0, 0, 0, List.of(a, b)));
        assertEquals(2, new Layout(1, 8, 0, 0, 0, 0, List.of(c, a)).runs().size());
        new Layout(1, 8, 0, 0, 0, 0, List.of(a, new Layout.Run(b.name(), 0, 1, b.bounds())));
    }
}
