package io.stratadb.storage;

/**
 * Tuning knobs for {@link LsmEngine}.
 *
 * @param memtableFlushBytes  memtable size that triggers a flush to an SSTable
 * @param bloomBitsPerKey     bloom filter bits per key (10 ≈ 1% false positives)
 * @param blockCacheBytes     capacity of the shared data-block LRU cache
 * @param walSyncMode         durability policy for the write-ahead log
 * @param compactionMinWidth  minimum number of similarly-sized tables merged in one compaction
 * @param compactionSizeRatio max ratio between the largest and smallest table in a merge run
 * @param compactionMaxTables table count that forces a full compaction regardless of sizes
 */
public record EngineOptions(
        long memtableFlushBytes,
        int bloomBitsPerKey,
        long blockCacheBytes,
        WalSyncMode walSyncMode,
        int compactionMinWidth,
        double compactionSizeRatio,
        int compactionMaxTables) {

    public enum WalSyncMode {
        /** fsync after every write: no acknowledged write is ever lost. */
        ALWAYS,
        /** fsync once per second in the background: at most ~1s of writes lost on power failure. */
        BATCHED,
        /** leave flushing to the OS: survives process crashes but not power loss. */
        NONE
    }

    public static EngineOptions defaults() {
        return new EngineOptions(4L << 20, 10, 32L << 20, WalSyncMode.BATCHED, 4, 4.0, 12);
    }

    public EngineOptions withMemtableFlushBytes(long bytes) {
        return new EngineOptions(bytes, bloomBitsPerKey, blockCacheBytes, walSyncMode,
                compactionMinWidth, compactionSizeRatio, compactionMaxTables);
    }

    public EngineOptions withBlockCacheBytes(long bytes) {
        return new EngineOptions(memtableFlushBytes, bloomBitsPerKey, bytes, walSyncMode,
                compactionMinWidth, compactionSizeRatio, compactionMaxTables);
    }

    public EngineOptions withWalSyncMode(WalSyncMode mode) {
        return new EngineOptions(memtableFlushBytes, bloomBitsPerKey, blockCacheBytes, mode,
                compactionMinWidth, compactionSizeRatio, compactionMaxTables);
    }

    public EngineOptions withCompaction(int minWidth, double sizeRatio, int maxTables) {
        return new EngineOptions(memtableFlushBytes, bloomBitsPerKey, blockCacheBytes, walSyncMode,
                minWidth, sizeRatio, maxTables);
    }
}
