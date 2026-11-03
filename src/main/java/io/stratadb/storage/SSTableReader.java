package io.stratadb.storage;

import java.io.Closeable;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.util.Iterator;
import java.util.NoSuchElementException;
import java.util.zip.CRC32C;

import static java.nio.file.StandardOpenOption.READ;

/**
 * Read side of an immutable SSTable. The sparse block index and bloom filter live in memory;
 * data blocks are fetched with positional reads (safe for concurrent use) through the shared
 * {@link BlockCache} and verified against their CRC32C before use.
 */
final class SSTableReader implements Closeable {

    private final long id;
    private final Path path;
    private final FileChannel channel;
    private final long fileSize;
    private final long entryCount;
    private final byte[][] firstKeys;
    private final long[] offsets;
    private final int[] lengths;
    private final int[] crcs;
    private final BloomFilter bloom;
    private final BlockCache cache;
    private final EngineStats stats;

    private SSTableReader(long id, Path path, FileChannel channel, long fileSize, long entryCount,
                          ByteBuffer index, BloomFilter bloom, BlockCache cache, EngineStats stats) {
        this.id = id;
        this.path = path;
        this.channel = channel;
        this.fileSize = fileSize;
        this.entryCount = entryCount;
        this.bloom = bloom;
        this.cache = cache;
        this.stats = stats;
        int blocks = index.getInt();
        firstKeys = new byte[blocks][];
        offsets = new long[blocks];
        lengths = new int[blocks];
        crcs = new int[blocks];
        for (int i = 0; i < blocks; i++) {
            firstKeys[i] = new byte[index.getInt()];
            index.get(firstKeys[i]);
            offsets[i] = index.getLong();
            lengths[i] = index.getInt();
            crcs[i] = index.getInt();
        }
    }

    static SSTableReader open(long id, Path path, BlockCache cache, EngineStats stats) throws IOException {
        FileChannel ch = FileChannel.open(path, READ);
        try {
            long size = ch.size();
            if (size < SSTableWriter.FOOTER_SIZE) {
                throw new CorruptionException(path + ": file too small to be an SSTable");
            }
            ByteBuffer footer = ByteBuffer.allocate(SSTableWriter.FOOTER_SIZE);
            IoUtil.readFully(ch, footer, size - SSTableWriter.FOOTER_SIZE);
            footer.flip();
            long indexOffset = footer.getLong();
            int indexLen = footer.getInt();
            long bloomOffset = footer.getLong();
            int bloomLen = footer.getInt();
            long entries = footer.getLong();
            if (footer.getLong() != SSTableWriter.MAGIC) {
                throw new CorruptionException(path + ": bad magic number");
            }
            ByteBuffer index = ByteBuffer.allocate(indexLen);
            IoUtil.readFully(ch, index, indexOffset);
            index.flip();
            ByteBuffer bloomBuf = ByteBuffer.allocate(bloomLen);
            IoUtil.readFully(ch, bloomBuf, bloomOffset);
            bloomBuf.flip();
            return new SSTableReader(id, path, ch, size, entries, index, BloomFilter.readFrom(bloomBuf), cache, stats);
        } catch (IOException | RuntimeException e) {
            ch.close();
            throw e;
        }
    }

    long id() {
        return id;
    }

    Path path() {
        return path;
    }

    long fileSize() {
        return fileSize;
    }

    long entryCount() {
        return entryCount;
    }

    /** Point lookup. Returns the stored value (possibly a tombstone), or null if this table has no entry. */
    Value get(byte[] key) throws IOException {
        if (!bloom.mightContain(key)) {
            stats.bloomFilterSkips.increment();
            return null;
        }
        int b = findBlock(key);
        if (b < 0) {
            return null;
        }
        ByteBuffer block = ByteBuffer.wrap(readBlock(b));
        while (block.hasRemaining()) {
            KeyValue kv = decode(block);
            int cmp = Bytes.COMPARATOR.compare(kv.key(), key);
            if (cmp == 0) {
                return kv.value();
            }
            if (cmp > 0) {
                break;
            }
        }
        stats.bloomFilterFalsePositives.increment();
        return null;
    }

    /** Iterates entries in key order starting at {@code from} (inclusive), or from the beginning if null. */
    Iterator<KeyValue> iterator(byte[] from) {
        int startBlock = from == null ? 0 : Math.max(0, findBlock(from));
        return new Iterator<>() {
            private int blockIdx = startBlock;
            private ByteBuffer block;
            private KeyValue next = advance();

            private KeyValue advance() {
                try {
                    while (true) {
                        if (block == null || !block.hasRemaining()) {
                            if (blockIdx >= firstKeys.length) {
                                return null;
                            }
                            block = ByteBuffer.wrap(readBlock(blockIdx++));
                        }
                        KeyValue kv = decode(block);
                        if (from == null || Bytes.COMPARATOR.compare(kv.key(), from) >= 0) {
                            return kv;
                        }
                    }
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            }

            @Override
            public boolean hasNext() {
                return next != null;
            }

            @Override
            public KeyValue next() {
                if (next == null) {
                    throw new NoSuchElementException();
                }
                KeyValue result = next;
                next = advance();
                return result;
            }
        };
    }

    /** Binary search for the last block whose first key is &lt;= key; -1 if key precedes the table. */
    private int findBlock(byte[] key) {
        int lo = 0;
        int hi = firstKeys.length - 1;
        int found = -1;
        while (lo <= hi) {
            int mid = (lo + hi) >>> 1;
            if (Bytes.COMPARATOR.compare(firstKeys[mid], key) <= 0) {
                found = mid;
                lo = mid + 1;
            } else {
                hi = mid - 1;
            }
        }
        return found;
    }

    private byte[] readBlock(int i) throws IOException {
        BlockCache.Key cacheKey = new BlockCache.Key(id, offsets[i]);
        byte[] cached = cache.get(cacheKey);
        if (cached != null) {
            return cached;
        }
        ByteBuffer buf = ByteBuffer.allocate(lengths[i]);
        IoUtil.readFully(channel, buf, offsets[i]);
        CRC32C crc = new CRC32C();
        crc.update(buf.array());
        if ((int) crc.getValue() != crcs[i]) {
            throw new CorruptionException(path + ": checksum mismatch in block at offset " + offsets[i]);
        }
        cache.put(cacheKey, buf.array());
        return buf.array();
    }

    private static KeyValue decode(ByteBuffer block) {
        byte[] key = new byte[block.getInt()];
        block.get(key);
        int valueLen = block.getInt();
        long expiresAt = block.getLong();
        byte[] data = null;
        if (valueLen >= 0) {
            data = new byte[valueLen];
            block.get(data);
        }
        return new KeyValue(key, new Value(data, expiresAt));
    }

    @Override
    public void close() throws IOException {
        channel.close();
    }
}
