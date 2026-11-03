package io.stratadb.storage;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.stream.Stream;

import static io.stratadb.storage.Bytes.str;
import static io.stratadb.storage.Bytes.utf8;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class LsmEngineTest {

    @TempDir
    Path dir;

    /** Tiny memtables force many flushes and compactions even in small tests. */
    private static EngineOptions smallOptions() {
        return EngineOptions.defaults()
                .withMemtableFlushBytes(16 * 1024)
                .withBlockCacheBytes(64 * 1024)
                .withWalSyncMode(EngineOptions.WalSyncMode.NONE)
                .withCompaction(4, 4.0, 10);
    }

    @Test
    void basicPutGetDelete() throws IOException {
        try (LsmEngine db = LsmEngine.open(dir, smallOptions())) {
            db.put(utf8("k"), utf8("v1"));
            assertEquals("v1", str(db.get(utf8("k"))));
            db.put(utf8("k"), utf8("v2"));
            assertEquals("v2", str(db.get(utf8("k"))));
            db.delete(utf8("k"));
            assertNull(db.get(utf8("k")));
            assertNull(db.get(utf8("never-written")));
        }
    }

    @Test
    void recoversUnflushedWritesFromWalAfterRestart() throws IOException {
        try (LsmEngine db = LsmEngine.open(dir, EngineOptions.defaults())) {
            for (int i = 0; i < 100; i++) {
                db.put(utf8("k" + i), utf8("v" + i));
            }
            db.delete(utf8("k5"));
            assertEquals(0, db.tableCount(), "everything should still be in the memtable");
        }
        try (LsmEngine db = LsmEngine.open(dir, EngineOptions.defaults())) {
            assertEquals(99, db.count());
            assertEquals("v42", str(db.get(utf8("k42"))));
            assertNull(db.get(utf8("k5")));
            assertEquals(101, db.stats().walRecordsReplayed());
        }
    }

    @Test
    void deletesShadowOlderValuesInSSTables() throws IOException {
        try (LsmEngine db = LsmEngine.open(dir, smallOptions())) {
            db.put(utf8("doomed"), utf8("old"));
            db.flush();
            db.delete(utf8("doomed"));
            db.flush();
            assertTrue(db.tableCount() >= 1);
            assertNull(db.get(utf8("doomed")));
            db.compact();
            assertNull(db.get(utf8("doomed")));
            assertEquals(0, db.count());
        }
    }

    @Test
    void compactionReducesTableCountAndPurgesGarbage() throws IOException {
        try (LsmEngine db = LsmEngine.open(dir, smallOptions())) {
            byte[] value = new byte[200];
            for (int round = 0; round < 5; round++) {
                for (int i = 0; i < 500; i++) {
                    db.put(utf8(String.format("key-%04d", i)), value);
                }
            }
            for (int i = 0; i < 250; i++) {
                db.delete(utf8(String.format("key-%04d", i)));
            }
            db.compact();
            assertEquals(1, db.tableCount());
            assertEquals(250, db.count());
            assertTrue(db.stats().compactions() > 0);
            // 250 live keys × ~220 bytes, with overwrites and tombstones gone.
            assertTrue(db.diskBytes() < 250 * 300, "disk usage after compaction: " + db.diskBytes());
        }
    }

    @Test
    void ttlExpiresKeys() throws Exception {
        try (LsmEngine db = LsmEngine.open(dir, smallOptions())) {
            db.put(utf8("short"), utf8("x"), System.currentTimeMillis() + 50);
            db.put(utf8("long"), utf8("y"), System.currentTimeMillis() + 60_000);
            assertEquals("x", str(db.get(utf8("short"))));
            Thread.sleep(80);
            assertNull(db.get(utf8("short")));
            assertEquals("y", str(db.get(utf8("long"))));
            db.compact();
            assertEquals(1, db.count());
        }
    }

    @Test
    void rangeScanMergesAllLayersInOrder() throws IOException {
        try (LsmEngine db = LsmEngine.open(dir, smallOptions())) {
            db.put(utf8("user:3"), utf8("c"));
            db.put(utf8("user:1"), utf8("a"));
            db.flush();
            db.put(utf8("user:2"), utf8("b"));
            db.put(utf8("user:1"), utf8("a2"));
            db.put(utf8("order:1"), utf8("o"));
            List<KeyValue> rows = db.scan(utf8("user:"), utf8("user;"), 10);
            assertEquals(List.of("user:1", "user:2", "user:3"), rows.stream().map(kv -> str(kv.key())).toList());
            assertEquals("a2", str(rows.get(0).value().data()));
            assertEquals(2, db.scan(null, null, 2).size());
        }
    }

    @Test
    void atomicUpdateIsLinearizableUnderContention() throws Exception {
        try (LsmEngine db = LsmEngine.open(dir, smallOptions())) {
            int threads = 8;
            int increments = 500;
            try (ExecutorService pool = Executors.newFixedThreadPool(threads)) {
                List<Future<?>> futures = new ArrayList<>();
                for (int t = 0; t < threads; t++) {
                    futures.add(pool.submit(() -> {
                        for (int i = 0; i < increments; i++) {
                            db.update(utf8("counter"), cur -> {
                                long n = cur == null ? 0 : Long.parseLong(str(cur.data()));
                                return Value.of(utf8(Long.toString(n + 1)));
                            });
                        }
                        return null;
                    }));
                }
                for (Future<?> f : futures) {
                    f.get();
                }
            }
            assertEquals(Integer.toString(threads * increments), str(db.get(utf8("counter"))));
        }
    }

    @Test
    void concurrentReadersSeeConsistentDataDuringFlushAndCompaction() throws Exception {
        try (LsmEngine db = LsmEngine.open(dir, smallOptions())) {
            for (int i = 0; i < 1_000; i++) {
                db.put(utf8("stable-" + i), utf8("value-" + i));
            }
            try (ExecutorService pool = Executors.newFixedThreadPool(5)) {
                Future<?> writer = pool.submit(() -> {
                    byte[] filler = new byte[100];
                    for (int i = 0; i < 20_000; i++) {
                        db.put(utf8("churn-" + (i % 3_000)), filler);
                    }
                    return null;
                });
                List<Future<?>> readers = new ArrayList<>();
                for (int r = 0; r < 4; r++) {
                    readers.add(pool.submit(() -> {
                        Random rnd = new Random();
                        while (!writer.isDone()) {
                            int i = rnd.nextInt(1_000);
                            assertEquals("value-" + i, str(db.get(utf8("stable-" + i))));
                        }
                        return null;
                    }));
                }
                writer.get();
                for (Future<?> f : readers) {
                    f.get();
                }
            }
            assertTrue(db.stats().flushes() > 5, "expected many flushes, got " + db.stats().flushes());
        }
    }

    /**
     * Model-based randomized test: apply the same random operations to the engine and to a
     * TreeMap, restarting the engine periodically, and require identical observable state.
     */
    @Test
    void randomizedOperationsMatchReferenceModelAcrossRestarts() throws IOException {
        Random rnd = new Random(42);
        TreeMap<String, String> model = new TreeMap<>();
        LsmEngine db = LsmEngine.open(dir, smallOptions());
        try {
            for (int op = 0; op < 30_000; op++) {
                String key = "k" + rnd.nextInt(2_000);
                int dice = rnd.nextInt(100);
                if (dice < 60) {
                    String value = "v" + op + "-" + "x".repeat(rnd.nextInt(50));
                    db.put(utf8(key), utf8(value));
                    model.put(key, value);
                } else if (dice < 80) {
                    db.delete(utf8(key));
                    model.remove(key);
                } else {
                    assertEquals(model.get(key), str(db.get(utf8(key))), "mismatch on " + key);
                }
                if (op % 7_500 == 7_499) {
                    db.close();
                    db = LsmEngine.open(dir, smallOptions());
                }
            }
            List<KeyValue> all = db.scan(null, null, Integer.MAX_VALUE);
            assertEquals(model.size(), all.size());
            int i = 0;
            for (Map.Entry<String, String> e : model.entrySet()) {
                assertEquals(e.getKey(), str(all.get(i).key()));
                assertEquals(e.getValue(), str(all.get(i).value().data()));
                i++;
            }
            assertTrue(db.stats().compactions() > 0 || db.tableCount() > 0);
        } finally {
            db.close();
        }
    }

    @Test
    void deletesOrphanedFilesAndRejectsConcurrentOpen() throws IOException {
        try (LsmEngine db = LsmEngine.open(dir, smallOptions())) {
            db.put(utf8("a"), utf8("1"));
            db.flush();
            assertThrows(IOException.class, () -> LsmEngine.open(dir, smallOptions()));
        }
        Path orphan = dir.resolve("999999.sst");
        Files.write(orphan, new byte[]{1, 2, 3});
        try (LsmEngine db = LsmEngine.open(dir, smallOptions())) {
            assertArrayEquals(utf8("1"), db.get(utf8("a")));
        }
        assertTrue(Files.notExists(orphan));
        try (Stream<Path> files = Files.list(dir)) {
            assertTrue(files.noneMatch(p -> p.toString().endsWith(".tmp")));
        }
    }
}
