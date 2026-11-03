package io.stratadb.storage;

import java.io.Closeable;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.function.BiConsumer;
import java.util.zip.CRC32C;

import static java.nio.file.StandardOpenOption.APPEND;
import static java.nio.file.StandardOpenOption.CREATE;
import static java.nio.file.StandardOpenOption.READ;
import static java.nio.file.StandardOpenOption.WRITE;

/**
 * Append-only redo log guarding the active memtable against crashes.
 *
 * <p>Record layout (big-endian):
 * <pre>
 *   crc32c:int | keyLen:int | valueLen:int (-1 = tombstone) | expiresAt:long | key | value
 * </pre>
 * The checksum covers everything after itself. On replay, the first record that is truncated or
 * fails its checksum marks the end of the log (a torn write from a crash); the file is truncated
 * there so subsequent appends start from a clean boundary.
 */
final class WriteAheadLog implements Closeable {

    static final int HEADER_SIZE = 20;

    private final Path path;
    private final FileChannel channel;
    private final boolean syncEveryWrite;

    private WriteAheadLog(Path path, FileChannel channel, boolean syncEveryWrite) {
        this.path = path;
        this.channel = channel;
        this.syncEveryWrite = syncEveryWrite;
    }

    static WriteAheadLog open(Path path, boolean syncEveryWrite) throws IOException {
        FileChannel ch = FileChannel.open(path, CREATE, WRITE, APPEND);
        return new WriteAheadLog(path, ch, syncEveryWrite);
    }

    Path path() {
        return path;
    }

    synchronized void append(byte[] key, Value value) throws IOException {
        int valueLen = value.isTombstone() ? -1 : value.data().length;
        ByteBuffer buf = ByteBuffer.allocate(HEADER_SIZE + key.length + Math.max(valueLen, 0));
        buf.position(4);
        buf.putInt(key.length).putInt(valueLen).putLong(value.expiresAt()).put(key);
        if (valueLen > 0) {
            buf.put(value.data());
        }
        CRC32C crc = new CRC32C();
        crc.update(buf.array(), 4, buf.capacity() - 4);
        buf.putInt(0, (int) crc.getValue());
        buf.flip();
        IoUtil.writeFully(channel, buf);
        if (syncEveryWrite) {
            channel.force(false);
        }
    }

    synchronized void sync() throws IOException {
        channel.force(false);
    }

    @Override
    public synchronized void close() throws IOException {
        if (channel.isOpen()) {
            channel.force(false);
            channel.close();
        }
    }

    /**
     * Replays every intact record into {@code sink}, truncating any torn or corrupt tail.
     *
     * @return the number of records replayed
     */
    static int replay(Path path, BiConsumer<byte[], Value> sink) throws IOException {
        try (FileChannel ch = FileChannel.open(path, READ, WRITE)) {
            long size = ch.size();
            long pos = 0;
            int count = 0;
            ByteBuffer header = ByteBuffer.allocate(HEADER_SIZE);
            while (pos + HEADER_SIZE <= size) {
                header.clear();
                IoUtil.readFully(ch, header, pos);
                header.flip();
                int expectedCrc = header.getInt();
                int keyLen = header.getInt();
                int valueLen = header.getInt();
                long expiresAt = header.getLong();
                long bodyLen = (long) keyLen + Math.max(valueLen, 0);
                if (keyLen < 0 || valueLen < -1 || pos + HEADER_SIZE + bodyLen > size) {
                    break;
                }
                ByteBuffer body = ByteBuffer.allocate((int) bodyLen);
                IoUtil.readFully(ch, body, pos + HEADER_SIZE);
                CRC32C crc = new CRC32C();
                crc.update(header.array(), 4, HEADER_SIZE - 4);
                crc.update(body.array());
                if ((int) crc.getValue() != expectedCrc) {
                    break;
                }
                byte[] key = Arrays.copyOfRange(body.array(), 0, keyLen);
                byte[] data = valueLen < 0 ? null : Arrays.copyOfRange(body.array(), keyLen, keyLen + valueLen);
                sink.accept(key, new Value(data, expiresAt));
                pos += HEADER_SIZE + bodyLen;
                count++;
            }
            if (pos < size) {
                ch.truncate(pos);
                ch.force(true);
            }
            return count;
        }
    }
}
