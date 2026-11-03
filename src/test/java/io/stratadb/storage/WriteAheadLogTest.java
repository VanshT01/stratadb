package io.stratadb.storage;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static io.stratadb.storage.Bytes.str;
import static io.stratadb.storage.Bytes.utf8;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class WriteAheadLogTest {

    @TempDir
    Path dir;

    @Test
    void replaysRecordsInOrderIncludingTombstonesAndExpiry() throws IOException {
        Path file = dir.resolve("1.wal");
        try (WriteAheadLog wal = WriteAheadLog.open(file, true)) {
            wal.append(utf8("a"), Value.of(utf8("1")));
            wal.append(utf8("b"), new Value(utf8("2"), 12345L));
            wal.append(utf8("a"), Value.tombstone());
        }
        List<KeyValue> out = new ArrayList<>();
        assertEquals(3, WriteAheadLog.replay(file, (k, v) -> out.add(new KeyValue(k, v))));
        assertEquals("1", str(out.get(0).value().data()));
        assertEquals(12345L, out.get(1).value().expiresAt());
        assertTrue(out.get(2).value().isTombstone());
    }

    @Test
    void truncatesTornTailFromCrashMidWrite() throws IOException {
        Path file = dir.resolve("1.wal");
        try (WriteAheadLog wal = WriteAheadLog.open(file, false)) {
            wal.append(utf8("k1"), Value.of(utf8("v1")));
            wal.append(utf8("k2"), Value.of(utf8("v2")));
        }
        long goodSize = Files.size(file);
        try (WriteAheadLog wal = WriteAheadLog.open(file, false)) {
            wal.append(utf8("k3"), Value.of(utf8("a-longer-value")));
        }
        // Simulate a crash that persisted only part of the last record.
        try (RandomAccessFile raf = new RandomAccessFile(file.toFile(), "rw")) {
            raf.setLength(goodSize + 7);
        }
        List<String> keys = new ArrayList<>();
        assertEquals(2, WriteAheadLog.replay(file, (k, v) -> keys.add(str(k))));
        assertEquals(List.of("k1", "k2"), keys);
        assertEquals(goodSize, Files.size(file), "torn tail should be truncated");
    }

    @Test
    void stopsAtCorruptedRecord() throws IOException {
        Path file = dir.resolve("1.wal");
        try (WriteAheadLog wal = WriteAheadLog.open(file, false)) {
            wal.append(utf8("k1"), Value.of(utf8("v1")));
            wal.append(utf8("k2"), Value.of(utf8("v2")));
        }
        long firstRecordSize = WriteAheadLog.HEADER_SIZE + 2 + 2;
        try (RandomAccessFile raf = new RandomAccessFile(file.toFile(), "rw")) {
            raf.seek(firstRecordSize + WriteAheadLog.HEADER_SIZE + 1); // flip a byte in record 2's key
            raf.write('X');
        }
        List<KeyValue> out = new ArrayList<>();
        assertEquals(1, WriteAheadLog.replay(file, (k, v) -> out.add(new KeyValue(k, v))));
        assertEquals("k1", str(out.get(0).key()));
    }
}
