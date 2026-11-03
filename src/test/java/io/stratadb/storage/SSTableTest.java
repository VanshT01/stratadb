package io.stratadb.storage;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;

import static io.stratadb.storage.Bytes.str;
import static io.stratadb.storage.Bytes.utf8;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SSTableTest {

    @TempDir
    Path dir;

    private final EngineStats stats = new EngineStats();

    private static String key(int i) {
        return String.format("key-%06d", i);
    }

    private Path writeTable(int n) throws IOException {
        List<KeyValue> entries = new ArrayList<>();
        for (int i = 0; i < n; i++) {
            Value v = i % 10 == 0 ? Value.tombstone() : Value.of(utf8("value-" + i));
            entries.add(new KeyValue(utf8(key(i)), v));
        }
        Path path = dir.resolve("1.sst");
        assertEquals(n, SSTableWriter.write(path, entries.iterator(), n, 10));
        return path;
    }

    @Test
    void pointLookupsAcrossManyBlocks() throws IOException {
        Path path = writeTable(5_000);
        try (SSTableReader table = SSTableReader.open(1, path, new BlockCache(1 << 20), stats)) {
            assertEquals(5_000, table.entryCount());
            for (int i = 0; i < 5_000; i++) {
                Value v = table.get(utf8(key(i)));
                assertNotNull(v, key(i));
                if (i % 10 == 0) {
                    assertTrue(v.isTombstone());
                } else {
                    assertEquals("value-" + i, str(v.data()));
                }
            }
            assertNull(table.get(utf8("aaa")));
            assertNull(table.get(utf8("key-999999")));
            assertNull(table.get(utf8("key-000001x")));
        }
    }

    @Test
    void iteratesInOrderFromArbitraryStartKey() throws IOException {
        Path path = writeTable(1_000);
        try (SSTableReader table = SSTableReader.open(1, path, new BlockCache(0), stats)) {
            Iterator<KeyValue> it = table.iterator(utf8("key-000500x"));
            assertEquals(key(501), str(it.next().key()));
            int count = 1;
            byte[] prev = utf8(key(501));
            while (it.hasNext()) {
                byte[] k = it.next().key();
                assertTrue(Bytes.COMPARATOR.compare(prev, k) < 0);
                prev = k;
                count++;
            }
            assertEquals(499, count);
        }
    }

    @Test
    void detectsCorruptedBlock() throws IOException {
        Path path = writeTable(100);
        try (RandomAccessFile raf = new RandomAccessFile(path.toFile(), "rw")) {
            raf.seek(20);
            raf.write(0x7f);
        }
        try (SSTableReader table = SSTableReader.open(1, path, new BlockCache(0), stats)) {
            assertThrows(CorruptionException.class, () -> table.get(utf8(key(1))));
        }
    }
}
