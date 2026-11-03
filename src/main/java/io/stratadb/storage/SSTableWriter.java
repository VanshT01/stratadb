package io.stratadb.storage;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.zip.CRC32C;

import static java.nio.file.StandardOpenOption.CREATE_NEW;
import static java.nio.file.StandardOpenOption.WRITE;

/**
 * Writes an immutable Sorted String Table.
 *
 * <p>File layout:
 * <pre>
 *   [data block 0] ... [data block N-1] [index] [bloom filter] [footer: 40 bytes]
 *
 *   data block : repeated { keyLen:int | key | valueLen:int (-1 = tombstone) | expiresAt:long | value }
 *   index      : blockCount:int, then per block { keyLen:int | firstKey | offset:long | length:int | crc32c:int }
 *   footer     : indexOffset:long | indexLen:int | bloomOffset:long | bloomLen:int | entryCount:long | magic:long
 * </pre>
 * Blocks are ~4 KiB so a point lookup costs at most one disk read after the in-memory index search.
 */
final class SSTableWriter {

    static final long MAGIC = 0x5354524154414442L; // "STRATADB"
    static final int FOOTER_SIZE = 40;
    static final int TARGET_BLOCK_SIZE = 4096;

    record IndexEntry(byte[] firstKey, long offset, int length, int crc) {
    }

    private SSTableWriter() {
    }

    /**
     * Writes {@code entries}, which must be in strictly increasing key order, to a new file.
     *
     * @return the number of entries written
     */
    static long write(Path path, Iterator<KeyValue> entries, int expectedKeys, int bloomBitsPerKey) throws IOException {
        BloomFilter bloom = BloomFilter.create(expectedKeys, bloomBitsPerKey);
        List<IndexEntry> index = new ArrayList<>();
        GrowableBuffer block = new GrowableBuffer(TARGET_BLOCK_SIZE * 2);
        long offset = 0;
        long count = 0;
        byte[] firstKey = null;

        try (FileChannel ch = FileChannel.open(path, CREATE_NEW, WRITE)) {
            while (entries.hasNext()) {
                KeyValue kv = entries.next();
                if (firstKey == null) {
                    firstKey = kv.key();
                }
                encodeEntry(block, kv);
                bloom.add(kv.key());
                count++;
                if (block.size() >= TARGET_BLOCK_SIZE) {
                    index.add(writeBlock(ch, block, firstKey, offset));
                    offset += block.size();
                    block.reset();
                    firstKey = null;
                }
            }
            if (block.size() > 0) {
                index.add(writeBlock(ch, block, firstKey, offset));
                offset += block.size();
            }

            int indexLen = 4;
            for (IndexEntry e : index) {
                indexLen += 4 + e.firstKey().length + 8 + 4 + 4;
            }
            ByteBuffer tail = ByteBuffer.allocate(indexLen + bloom.serializedSize() + FOOTER_SIZE);
            tail.putInt(index.size());
            for (IndexEntry e : index) {
                tail.putInt(e.firstKey().length).put(e.firstKey()).putLong(e.offset()).putInt(e.length()).putInt(e.crc());
            }
            long bloomOffset = offset + indexLen;
            bloom.writeTo(tail);
            tail.putLong(offset).putInt(indexLen).putLong(bloomOffset).putInt(bloom.serializedSize())
                    .putLong(count).putLong(MAGIC);
            tail.flip();
            IoUtil.writeFully(ch, tail);
            ch.force(true);
        }
        IoUtil.fsyncDirectory(path.getParent());
        return count;
    }

    private static void encodeEntry(GrowableBuffer out, KeyValue kv) {
        Value v = kv.value();
        out.putInt(kv.key().length);
        out.put(kv.key());
        out.putInt(v.isTombstone() ? -1 : v.data().length);
        out.putLong(v.expiresAt());
        if (!v.isTombstone()) {
            out.put(v.data());
        }
    }

    private static IndexEntry writeBlock(FileChannel ch, GrowableBuffer block, byte[] firstKey, long offset)
            throws IOException {
        CRC32C crc = new CRC32C();
        crc.update(block.array(), 0, block.size());
        IoUtil.writeFully(ch, ByteBuffer.wrap(block.array(), 0, block.size()));
        return new IndexEntry(firstKey, offset, block.size(), (int) crc.getValue());
    }

    /** Minimal growable big-endian byte buffer. */
    private static final class GrowableBuffer {
        private byte[] buf;
        private int size;

        GrowableBuffer(int initialCapacity) {
            buf = new byte[initialCapacity];
        }

        void putInt(int v) {
            ensure(4);
            buf[size++] = (byte) (v >>> 24);
            buf[size++] = (byte) (v >>> 16);
            buf[size++] = (byte) (v >>> 8);
            buf[size++] = (byte) v;
        }

        void putLong(long v) {
            putInt((int) (v >>> 32));
            putInt((int) v);
        }

        void put(byte[] b) {
            ensure(b.length);
            System.arraycopy(b, 0, buf, size, b.length);
            size += b.length;
        }

        private void ensure(int extra) {
            if (size + extra > buf.length) {
                buf = java.util.Arrays.copyOf(buf, Math.max(buf.length * 2, size + extra));
            }
        }

        byte[] array() {
            return buf;
        }

        int size() {
            return size;
        }

        void reset() {
            size = 0;
        }
    }
}
