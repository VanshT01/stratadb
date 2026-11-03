package io.stratadb.storage;

import java.util.Iterator;
import java.util.Map;
import java.util.NavigableMap;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * The in-memory, mutable top layer of the tree: a lock-free concurrent skip list.
 * Readers never block writers. Once full it is frozen and flushed to an SSTable.
 */
final class MemTable {

    /** Rough per-entry cost of skip-list nodes and object headers. */
    private static final int ENTRY_OVERHEAD = 64;

    private final ConcurrentSkipListMap<byte[], Value> map = new ConcurrentSkipListMap<>(Bytes.COMPARATOR);
    private final AtomicLong approximateBytes = new AtomicLong();

    void put(byte[] key, Value value) {
        map.put(key, value);
        approximateBytes.addAndGet(key.length + value.footprint() + ENTRY_OVERHEAD);
    }

    Value get(byte[] key) {
        return map.get(key);
    }

    /** Iterates entries (including tombstones) in key order, starting at {@code from} inclusive. */
    Iterator<KeyValue> iterator(byte[] from) {
        NavigableMap<byte[], Value> view = from == null ? map : map.tailMap(from, true);
        Iterator<Map.Entry<byte[], Value>> it = view.entrySet().iterator();
        return new Iterator<>() {
            @Override
            public boolean hasNext() {
                return it.hasNext();
            }

            @Override
            public KeyValue next() {
                Map.Entry<byte[], Value> e = it.next();
                return new KeyValue(e.getKey(), e.getValue());
            }
        };
    }

    long approximateBytes() {
        return approximateBytes.get();
    }

    int size() {
        return map.size();
    }

    boolean isEmpty() {
        return map.isEmpty();
    }
}
