package io.stratadb.storage;

import java.io.Closeable;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.io.UncheckedIOException;
import java.nio.channels.ClosedChannelException;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.OverlappingFileLockException;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.Spliterator;
import java.util.Spliterators;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Predicate;
import java.util.function.UnaryOperator;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.StreamSupport;

import static java.lang.System.Logger.Level.ERROR;
import static java.lang.System.Logger.Level.INFO;
import static java.lang.System.Logger.Level.WARNING;
import static java.nio.file.StandardOpenOption.CREATE;
import static java.nio.file.StandardOpenOption.WRITE;

/**
 * A log-structured merge-tree key-value store.
 *
 * <h2>Write path</h2>
 * A write is appended to the {@link WriteAheadLog} and then inserted into the active
 * {@link MemTable}. When the memtable fills, it is frozen ("immutable"), a fresh memtable and WAL
 * take its place, and a background thread flushes the frozen one to a new {@link SSTableReader
 * SSTable}. If a second memtable fills before the first flush finishes, writers stall (backpressure).
 *
 * <h2>Read path</h2>
 * Point reads check the active memtable, the immutable memtable, then SSTables newest to oldest,
 * returning the first hit. Bloom filters let most SSTables be skipped without I/O. Range scans
 * k-way merge all layers with {@link MergingIterator}.
 *
 * <h2>Compaction</h2>
 * A background thread merges similarly-sized adjacent tables ({@link TieredCompactionPolicy}),
 * discarding shadowed versions, and dropping tombstones and expired keys once they reach the
 * oldest table.
 *
 * <h2>Concurrency</h2>
 * Writers are serialized by {@code writeMutex} (single-writer, like LevelDB). The layer structure
 * is guarded by a read-write lock: reads share it, and flush/compaction hold it exclusively only
 * for the instant they swap in new tables, so heavy I/O never blocks readers.
 *
 * <h2>Crash safety</h2>
 * On open, SSTables listed in the {@link Manifest} are loaded, unreferenced files are deleted, and
 * any surviving WALs are replayed and flushed. Every component checksums its data.
 */
public final class LsmEngine implements Closeable {

    private static final System.Logger LOG = System.getLogger(LsmEngine.class.getName());
    private static final Pattern DATA_FILE = Pattern.compile("(\\d+)\\.(sst|wal)");

    private final Path dir;
    private final EngineOptions options;
    private final EngineStats stats = new EngineStats();
    private final BlockCache blockCache;
    private final TieredCompactionPolicy compactionPolicy;
    private final AtomicLong nextFileId = new AtomicLong();
    private final FileChannel lockChannel;
    private final FileLock dirLock;

    /** Serializes writers: WAL appends, memtable rotation and read-modify-write updates. */
    private final Object writeMutex = new Object();
    /** Guards the layer structure. Reads hold it shared; flush/compaction swap layers exclusively. */
    private final ReentrantReadWriteLock stateLock = new ReentrantReadWriteLock();

    private MemTable active;
    private WriteAheadLog wal;
    private MemTable immutable;
    /** Live SSTables, newest first. Replaced wholesale, never mutated. */
    private List<SSTableReader> tables;

    private final ExecutorService flushExecutor = Executors.newSingleThreadExecutor(daemon("strata-flush"));
    private final ExecutorService compactionExecutor = Executors.newSingleThreadExecutor(daemon("strata-compaction"));
    private final ScheduledExecutorService walSyncer;
    private final AtomicBoolean compactionScheduled = new AtomicBoolean();
    /** Guarded by writeMutex. */
    private Future<?> pendingFlush = CompletableFuture.completedFuture(null);
    private volatile boolean closed;

    public static LsmEngine open(Path dir) throws IOException {
        return open(dir, EngineOptions.defaults());
    }

    public static LsmEngine open(Path dir, EngineOptions options) throws IOException {
        return new LsmEngine(dir, options);
    }

    private LsmEngine(Path dir, EngineOptions options) throws IOException {
        this.dir = dir;
        this.options = options;
        this.blockCache = new BlockCache(options.blockCacheBytes());
        this.compactionPolicy = new TieredCompactionPolicy(
                options.compactionMinWidth(), options.compactionSizeRatio(), options.compactionMaxTables());
        Files.createDirectories(dir);

        lockChannel = FileChannel.open(dir.resolve("LOCK"), CREATE, WRITE);
        FileLock lock;
        try {
            lock = lockChannel.tryLock();
        } catch (OverlappingFileLockException e) {
            lock = null;
        }
        if (lock == null) {
            lockChannel.close();
            flushExecutor.shutdown();
            compactionExecutor.shutdown();
            throw new IOException(dir + " is already in use by another StrataDB instance");
        }
        dirLock = lock;

        try {
            recover();
        } catch (IOException | RuntimeException e) {
            flushExecutor.shutdown();
            compactionExecutor.shutdown();
            dirLock.release();
            lockChannel.close();
            throw e;
        }

        if (options.walSyncMode() == EngineOptions.WalSyncMode.BATCHED) {
            walSyncer = Executors.newSingleThreadScheduledExecutor(daemon("strata-wal-sync"));
            walSyncer.scheduleWithFixedDelay(this::syncWal, 1, 1, TimeUnit.SECONDS);
        } else {
            walSyncer = null;
        }
        maybeScheduleCompaction();
    }

    // ------------------------------------------------------------------ recovery

    private void recover() throws IOException {
        Manifest.State manifest = Manifest.load(dir);
        Set<Long> live = new HashSet<>(manifest.tableIds());
        long maxId = manifest.nextFileId() - 1;
        List<Path> wals = new ArrayList<>();
        try (DirectoryStream<Path> files = Files.newDirectoryStream(dir)) {
            for (Path p : files) {
                Matcher m = DATA_FILE.matcher(p.getFileName().toString());
                if (!m.matches()) {
                    continue;
                }
                long id = Long.parseLong(m.group(1));
                maxId = Math.max(maxId, id);
                if (m.group(2).equals("wal")) {
                    wals.add(p);
                } else if (!live.contains(id)) {
                    LOG.log(INFO, "Deleting orphaned SSTable {0}", p.getFileName());
                    Files.delete(p);
                }
            }
        }
        nextFileId.set(maxId + 1);

        List<SSTableReader> loaded = new ArrayList<>();
        for (long id : manifest.tableIds()) {
            loaded.add(SSTableReader.open(id, sstPath(id), blockCache, stats));
        }
        tables = List.copyOf(loaded);

        wals.sort(Comparator.comparingLong(LsmEngine::fileId));
        MemTable recovered = new MemTable();
        for (Path p : wals) {
            stats.walRecordsReplayed.add(WriteAheadLog.replay(p, recovered::put));
        }
        if (!recovered.isEmpty()) {
            tables = prepend(writeTable(recovered), tables);
            LOG.log(INFO, "Recovered {0} keys from {1} write-ahead log(s)", recovered.size(), wals.size());
        }
        saveManifest();
        for (Path p : wals) {
            Files.delete(p);
        }
        active = new MemTable();
        wal = openNewWal();
    }

    // ------------------------------------------------------------------ writes

    public void put(byte[] key, byte[] value) throws IOException {
        put(key, value, Value.NO_EXPIRY);
    }

    /** Stores {@code value} under {@code key}, expiring at {@code expiresAt} epoch millis (0 = never). */
    public void put(byte[] key, byte[] value, long expiresAt) throws IOException {
        Objects.requireNonNull(value, "value");
        write(key, new Value(value, expiresAt));
    }

    public void delete(byte[] key) throws IOException {
        write(key, Value.tombstone());
    }

    /**
     * Atomic read-modify-write. {@code fn} receives the live value (or null if absent/expired) and
     * returns the value to store, a {@link Value#tombstone()} to delete, or null to leave the key
     * unchanged. No other write can interleave. Exceptions thrown by {@code fn} abort the update.
     *
     * @return the live value after the update, or null if the key is absent
     */
    public Value update(byte[] key, UnaryOperator<Value> fn) throws IOException {
        synchronized (writeMutex) {
            Value current = getValue(key);
            Value next = fn.apply(current);
            if (next == null) {
                return current;
            }
            writeLocked(key, next);
            return next.isDead(System.currentTimeMillis()) ? null : next;
        }
    }

    private void write(byte[] key, Value value) throws IOException {
        Objects.requireNonNull(key, "key");
        synchronized (writeMutex) {
            writeLocked(key, value);
        }
    }

    private void writeLocked(byte[] key, Value value) throws IOException {
        ensureOpen();
        wal.append(key, value);
        active.put(key, value);
        stats.writes.increment();
        if (active.approximateBytes() >= options.memtableFlushBytes()) {
            rotateMemTable();
        }
    }

    /** Freezes the active memtable and schedules its flush. Caller holds writeMutex. */
    private void rotateMemTable() throws IOException {
        awaitPendingFlush(); // at most one immutable memtable: stall writers until the last flush lands
        WriteAheadLog newWal = openNewWal();
        MemTable frozen;
        WriteAheadLog frozenWal;
        stateLock.writeLock().lock();
        try {
            frozen = active;
            frozenWal = wal;
            immutable = frozen;
            active = new MemTable();
            wal = newWal;
        } finally {
            stateLock.writeLock().unlock();
        }
        frozenWal.close();
        pendingFlush = flushExecutor.submit(() -> {
            flushImmutable(frozen, frozenWal.path());
            return null;
        });
    }

    private void awaitPendingFlush() throws IOException {
        if (pendingFlush.isDone()) {
            checkFlushSucceeded();
            return;
        }
        long start = System.nanoTime();
        checkFlushSucceeded();
        stats.writeStallMillis.add(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start));
    }

    private void checkFlushSucceeded() throws IOException {
        try {
            pendingFlush.get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new InterruptedIOException("interrupted waiting for memtable flush");
        } catch (ExecutionException e) {
            throw new IOException("background flush failed; engine is read-only", e.getCause());
        }
    }

    private void flushImmutable(MemTable mem, Path walPath) throws IOException {
        SSTableReader table = writeTable(mem);
        stateLock.writeLock().lock();
        try {
            tables = prepend(table, tables);
            immutable = null;
            saveManifest();
        } finally {
            stateLock.writeLock().unlock();
        }
        Files.deleteIfExists(walPath);
        stats.flushes.increment();
        maybeScheduleCompaction();
    }

    private SSTableReader writeTable(MemTable mem) throws IOException {
        long id = nextFileId.getAndIncrement();
        Path path = sstPath(id);
        SSTableWriter.write(path, mem.iterator(null), mem.size(), options.bloomBitsPerKey());
        stats.bytesFlushed.add(Files.size(path));
        return SSTableReader.open(id, path, blockCache, stats);
    }

    /** Forces the active memtable to an SSTable and waits for it to land. */
    public void flush() throws IOException {
        synchronized (writeMutex) {
            ensureOpen();
            if (!active.isEmpty()) {
                rotateMemTable();
            }
            awaitPendingFlush();
        }
    }

    private void syncWal() {
        WriteAheadLog current;
        synchronized (writeMutex) {
            current = wal;
        }
        try {
            current.sync();
        } catch (ClosedChannelException ignored) {
            // Rotated away concurrently; close() already forced it.
        } catch (IOException e) {
            LOG.log(WARNING, "Background WAL sync failed", e);
        }
    }

    // ------------------------------------------------------------------ reads

    /** Returns the live value for {@code key}, or null if absent, deleted or expired. */
    public byte[] get(byte[] key) throws IOException {
        Value v = getValue(key);
        return v == null ? null : v.data();
    }

    /** Like {@link #get} but also exposes the expiry time. */
    public Value getValue(byte[] key) throws IOException {
        stats.reads.increment();
        Value v = lookup(key);
        return v == null || v.isDead(System.currentTimeMillis()) ? null : v;
    }

    private Value lookup(byte[] key) throws IOException {
        stateLock.readLock().lock();
        try {
            ensureOpen();
            Value v = active.get(key);
            if (v != null) {
                return v;
            }
            if (immutable != null && (v = immutable.get(key)) != null) {
                return v;
            }
            for (SSTableReader table : tables) {
                if ((v = table.get(key)) != null) {
                    return v;
                }
            }
            return null;
        } finally {
            stateLock.readLock().unlock();
        }
    }

    /** Returns up to {@code limit} live entries with {@code from <= key < to}, in key order. Null bounds are open. */
    public List<KeyValue> scan(byte[] from, byte[] to, int limit) throws IOException {
        List<KeyValue> out = new ArrayList<>();
        if (limit > 0) {
            forEachLive(from, to, kv -> {
                out.add(kv);
                return out.size() < limit;
            });
        }
        return out;
    }

    /** Counts live keys. O(n): an LSM tree cannot know how many writes are overwrites without merging. */
    public long count() throws IOException {
        long[] n = {0};
        forEachLive(null, null, kv -> {
            n[0]++;
            return true;
        });
        return n[0];
    }

    private void forEachLive(byte[] from, byte[] to, Predicate<KeyValue> visitor) throws IOException {
        stateLock.readLock().lock();
        try {
            ensureOpen();
            List<Iterator<KeyValue>> sources = new ArrayList<>();
            sources.add(active.iterator(from));
            if (immutable != null) {
                sources.add(immutable.iterator(from));
            }
            for (SSTableReader table : tables) {
                sources.add(table.iterator(from));
            }
            MergingIterator it = new MergingIterator(sources);
            long now = System.currentTimeMillis();
            while (it.hasNext()) {
                KeyValue kv = it.next();
                if (to != null && Bytes.COMPARATOR.compare(kv.key(), to) >= 0) {
                    break;
                }
                if (!kv.value().isDead(now) && !visitor.test(kv)) {
                    break;
                }
            }
        } catch (UncheckedIOException e) {
            throw e.getCause();
        } finally {
            stateLock.readLock().unlock();
        }
    }

    // ------------------------------------------------------------------ compaction

    private void maybeScheduleCompaction() {
        if (closed || !compactionScheduled.compareAndSet(false, true)) {
            return;
        }
        try {
            compactionExecutor.execute(() -> {
                try {
                    while (!closed && compactOnce(false)) {
                        // keep going while the policy finds work
                    }
                } catch (IOException | RuntimeException e) {
                    LOG.log(ERROR, "Background compaction failed", e);
                } finally {
                    compactionScheduled.set(false);
                }
            });
        } catch (RejectedExecutionException e) {
            compactionScheduled.set(false);
        }
    }

    /** Flushes the memtable and merges every SSTable into one, purging all tombstones and expired keys. */
    public void compact() throws IOException {
        flush();
        try {
            compactionExecutor.submit(() -> compactOnce(true)).get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new InterruptedIOException("interrupted waiting for compaction");
        } catch (ExecutionException e) {
            if (e.getCause() instanceof IOException io) {
                throw io;
            }
            throw new IOException("compaction failed", e.getCause());
        }
    }

    /** Runs one compaction on the compaction thread. Returns true if any tables were merged. */
    private boolean compactOnce(boolean full) throws IOException {
        List<SSTableReader> snapshot;
        stateLock.readLock().lock();
        try {
            snapshot = tables;
        } finally {
            stateLock.readLock().unlock();
        }
        TieredCompactionPolicy.Selection sel = full
                ? (snapshot.isEmpty() ? null : new TieredCompactionPolicy.Selection(0, snapshot.size()))
                : compactionPolicy.pick(snapshot);
        if (sel == null) {
            return false;
        }
        List<SSTableReader> inputs = List.copyOf(snapshot.subList(sel.from(), sel.to()));
        // Tombstones only need to survive while an older table might hold the key they delete.
        boolean bottommost = sel.to() == snapshot.size();
        long now = System.currentTimeMillis();
        long expectedKeys = 0;
        long inputBytes = 0;
        List<Iterator<KeyValue>> sources = new ArrayList<>();
        for (SSTableReader t : inputs) {
            sources.add(t.iterator(null));
            expectedKeys += t.entryCount();
            inputBytes += t.fileSize();
        }
        Iterator<KeyValue> merged = StreamSupport
                .stream(Spliterators.spliteratorUnknownSize(new MergingIterator(sources), Spliterator.ORDERED), false)
                // An expired key must keep shadowing older versions, so it becomes a tombstone...
                .map(kv -> !bottommost && kv.value().isExpired(now) ? new KeyValue(kv.key(), Value.tombstone()) : kv)
                // ...unless nothing older exists, in which case it can vanish entirely.
                .filter(kv -> !(bottommost && kv.value().isDead(now)))
                .iterator();

        long id = nextFileId.getAndIncrement();
        Path path = sstPath(id);
        long written;
        try {
            written = SSTableWriter.write(path, merged, (int) Math.min(Integer.MAX_VALUE, expectedKeys),
                    options.bloomBitsPerKey());
        } catch (UncheckedIOException e) {
            Files.deleteIfExists(path);
            throw e.getCause();
        }
        SSTableReader output = null;
        if (written > 0) {
            output = SSTableReader.open(id, path, blockCache, stats);
            stats.bytesCompacted.add(output.fileSize());
        } else {
            Files.delete(path);
        }

        stateLock.writeLock().lock();
        try {
            // Flushes may have prepended newer tables meanwhile; the inputs are still one contiguous run.
            List<SSTableReader> current = tables;
            int start = current.indexOf(inputs.get(0));
            List<SSTableReader> next = new ArrayList<>(current.subList(0, start));
            if (output != null) {
                next.add(output);
            }
            next.addAll(current.subList(start + inputs.size(), current.size()));
            tables = List.copyOf(next);
            saveManifest();
        } finally {
            stateLock.writeLock().unlock();
        }
        for (SSTableReader t : inputs) {
            blockCache.invalidate(t.id());
            t.close();
            Files.deleteIfExists(t.path());
        }
        stats.compactions.increment();
        LOG.log(INFO, "Compacted {0} tables ({1} KiB) into {2} keys ({3} KiB){4}",
                inputs.size(), inputBytes / 1024, written, output == null ? 0 : output.fileSize() / 1024,
                bottommost ? ", purging tombstones" : "");
        return true;
    }

    // ------------------------------------------------------------------ introspection

    public EngineStats stats() {
        return stats;
    }

    public BlockCache blockCache() {
        return blockCache;
    }

    public EngineOptions options() {
        return options;
    }

    public int tableCount() {
        stateLock.readLock().lock();
        try {
            return tables.size();
        } finally {
            stateLock.readLock().unlock();
        }
    }

    /** File sizes of the live SSTables, newest first. */
    public List<Long> tableSizes() {
        stateLock.readLock().lock();
        try {
            return tables.stream().map(SSTableReader::fileSize).toList();
        } finally {
            stateLock.readLock().unlock();
        }
    }

    public long diskBytes() {
        stateLock.readLock().lock();
        try {
            return tables.stream().mapToLong(SSTableReader::fileSize).sum();
        } finally {
            stateLock.readLock().unlock();
        }
    }

    public long memtableBytes() {
        stateLock.readLock().lock();
        try {
            return active.approximateBytes() + (immutable == null ? 0 : immutable.approximateBytes());
        } finally {
            stateLock.readLock().unlock();
        }
    }

    // ------------------------------------------------------------------ lifecycle

    @Override
    public void close() throws IOException {
        synchronized (writeMutex) {
            if (closed) {
                return;
            }
            try {
                awaitPendingFlush();
            } finally {
                closed = true;
            }
        }
        if (walSyncer != null) {
            walSyncer.shutdownNow();
        }
        flushExecutor.shutdown();
        compactionExecutor.shutdown();
        try {
            flushExecutor.awaitTermination(1, TimeUnit.MINUTES);
            compactionExecutor.awaitTermination(5, TimeUnit.MINUTES);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        stateLock.writeLock().lock();
        try {
            wal.close(); // the active memtable is not flushed: its WAL is replayed on next open
            for (SSTableReader t : tables) {
                t.close();
            }
        } finally {
            stateLock.writeLock().unlock();
            dirLock.release();
            lockChannel.close();
        }
    }

    private void ensureOpen() {
        if (closed) {
            throw new IllegalStateException("engine is closed");
        }
    }

    // ------------------------------------------------------------------ helpers

    private WriteAheadLog openNewWal() throws IOException {
        long id = nextFileId.getAndIncrement();
        return WriteAheadLog.open(dir.resolve(String.format("%06d.wal", id)),
                options.walSyncMode() == EngineOptions.WalSyncMode.ALWAYS);
    }

    private Path sstPath(long id) {
        return dir.resolve(String.format("%06d.sst", id));
    }

    private static long fileId(Path p) {
        Matcher m = DATA_FILE.matcher(p.getFileName().toString());
        return m.matches() ? Long.parseLong(m.group(1)) : -1;
    }

    private void saveManifest() throws IOException {
        Manifest.save(dir, new Manifest.State(nextFileId.get(), tables.stream().map(SSTableReader::id).toList()));
    }

    private static List<SSTableReader> prepend(SSTableReader head, List<SSTableReader> rest) {
        List<SSTableReader> out = new ArrayList<>(rest.size() + 1);
        out.add(head);
        out.addAll(rest);
        return List.copyOf(out);
    }

    private static ThreadFactory daemon(String name) {
        return r -> {
            Thread t = new Thread(r, name);
            t.setDaemon(true);
            return t;
        };
    }
}
