package io.stratadb.storage;

import java.util.Arrays;
import java.util.Comparator;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.PriorityQueue;

/**
 * K-way merge of sorted sources into a single sorted stream using a min-heap.
 *
 * <p>Sources are ordered newest first. When several sources hold the same key, only the entry
 * from the newest source is emitted; the older versions are shadowed and skipped. This is how
 * reads see a consistent view across memtables and SSTables, and how compaction discards
 * overwritten data. Runs in O(N log K).
 */
final class MergingIterator implements Iterator<KeyValue> {

    private static final class Cursor {
        final int priority;
        final Iterator<KeyValue> source;
        KeyValue head;

        Cursor(int priority, Iterator<KeyValue> source) {
            this.priority = priority;
            this.source = source;
        }
    }

    private final PriorityQueue<Cursor> heap = new PriorityQueue<>(
            Comparator.<Cursor, byte[]>comparing(c -> c.head.key(), Bytes.COMPARATOR)
                    .thenComparingInt(c -> c.priority));

    MergingIterator(List<Iterator<KeyValue>> newestFirst) {
        for (int i = 0; i < newestFirst.size(); i++) {
            advance(new Cursor(i, newestFirst.get(i)));
        }
    }

    private void advance(Cursor c) {
        if (c.source.hasNext()) {
            c.head = c.source.next();
            heap.add(c);
        }
    }

    @Override
    public boolean hasNext() {
        return !heap.isEmpty();
    }

    @Override
    public KeyValue next() {
        Cursor top = heap.poll();
        if (top == null) {
            throw new NoSuchElementException();
        }
        KeyValue result = top.head;
        advance(top);
        while (!heap.isEmpty() && Arrays.equals(heap.peek().head.key(), result.key())) {
            advance(heap.poll());
        }
        return result;
    }
}
