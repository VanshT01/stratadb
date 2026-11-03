package io.stratadb.storage;

import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.atomic.LongAdder;

/** A byte-bounded LRU cache of decoded SSTable data blocks, shared by all tables in an engine. */
public final class BlockCache {

    record Key(long fileId, long offset) {
    }

    private final long capacityBytes;
    private final LinkedHashMap<Key, byte[]> blocks = new LinkedHashMap<>(256, 0.75f, true);
    private long usedBytes;
    private final LongAdder hits = new LongAdder();
    private final LongAdder misses = new LongAdder();

    public BlockCache(long capacityBytes) {
        this.capacityBytes = capacityBytes;
    }

    synchronized byte[] get(Key key) {
        byte[] block = blocks.get(key);
        if (block == null) {
            misses.increment();
        } else {
            hits.increment();
        }
        return block;
    }

    synchronized void put(Key key, byte[] block) {
        if (block.length > capacityBytes) {
            return;
        }
        byte[] previous = blocks.put(key, block);
        usedBytes += block.length - (previous == null ? 0 : previous.length);
        Iterator<byte[]> lru = blocks.values().iterator();
        while (usedBytes > capacityBytes && lru.hasNext()) {
            usedBytes -= lru.next().length;
            lru.remove();
        }
    }

    /** Drops every block belonging to a file that compaction has deleted. */
    synchronized void invalidate(long fileId) {
        Iterator<Map.Entry<Key, byte[]>> it = blocks.entrySet().iterator();
        while (it.hasNext()) {
            Map.Entry<Key, byte[]> e = it.next();
            if (e.getKey().fileId() == fileId) {
                usedBytes -= e.getValue().length;
                it.remove();
            }
        }
    }

    public long hits() {
        return hits.sum();
    }

    public long misses() {
        return misses.sum();
    }

    public synchronized long usedBytes() {
        return usedBytes;
    }
}
