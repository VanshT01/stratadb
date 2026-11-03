package io.stratadb.storage;

import java.util.concurrent.atomic.LongAdder;

/** Lock-free engine counters, exposed through the server's INFO command. */
public final class EngineStats {

    final LongAdder writes = new LongAdder();
    final LongAdder reads = new LongAdder();
    final LongAdder flushes = new LongAdder();
    final LongAdder compactions = new LongAdder();
    final LongAdder bytesFlushed = new LongAdder();
    final LongAdder bytesCompacted = new LongAdder();
    final LongAdder bloomFilterSkips = new LongAdder();
    final LongAdder bloomFilterFalsePositives = new LongAdder();
    final LongAdder writeStallMillis = new LongAdder();
    final LongAdder walRecordsReplayed = new LongAdder();

    public long writes() {
        return writes.sum();
    }

    public long reads() {
        return reads.sum();
    }

    public long flushes() {
        return flushes.sum();
    }

    public long compactions() {
        return compactions.sum();
    }

    public long bytesFlushed() {
        return bytesFlushed.sum();
    }

    public long bytesCompacted() {
        return bytesCompacted.sum();
    }

    public long bloomFilterSkips() {
        return bloomFilterSkips.sum();
    }

    public long bloomFilterFalsePositives() {
        return bloomFilterFalsePositives.sum();
    }

    public long writeStallMillis() {
        return writeStallMillis.sum();
    }

    public long walRecordsReplayed() {
        return walRecordsReplayed.sum();
    }
}
