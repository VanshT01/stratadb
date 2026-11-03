package io.stratadb.server;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * Incremental parser for RESP2 client requests.
 *
 * <p>Bytes arrive from the socket in arbitrary chunks; {@link #append} buffers them and
 * {@link #next} extracts one complete command at a time, returning null when the buffer holds
 * only a partial frame. This makes pipelining (many commands per read) and fragmentation (one
 * command across many reads) both work naturally. Supports multibulk frames
 * ({@code *2\r\n$3\r\nGET\r\n$1\r\nk\r\n}) and inline commands ({@code GET k\r\n}) for telnet.
 */
public final class RespReader {

    static final int MAX_LINE = 64 * 1024;
    static final int MAX_BULK = 512 * 1024 * 1024;
    static final int MAX_ARGS = 1024 * 1024;

    private byte[] buf = new byte[16 * 1024];
    private int readPos;
    private int writePos;

    public void append(ByteBuffer src) {
        int n = src.remaining();
        ensureWritable(n);
        src.get(buf, writePos, n);
        writePos += n;
    }

    public void append(byte[] src) {
        append(ByteBuffer.wrap(src));
    }

    /** Returns the next complete command's arguments, or null if more input is needed. */
    public List<byte[]> next() throws RespException {
        if (readPos == writePos) {
            return null;
        }
        List<byte[]> result = buf[readPos] == '*' ? parseMultiBulk() : parseInline();
        if (readPos == writePos) {
            readPos = writePos = 0;
        }
        return result;
    }

    private List<byte[]> parseMultiBulk() throws RespException {
        int pos = readPos;
        int lineEnd = findCrlf(pos);
        if (lineEnd < 0) {
            return null;
        }
        int count = parseInt(pos + 1, lineEnd);
        pos = lineEnd + 2;
        if (count > MAX_ARGS) {
            throw new RespException("invalid multibulk length");
        }
        if (count <= 0) {
            readPos = pos;
            return List.of();
        }
        List<byte[]> args = new ArrayList<>(Math.min(count, 64));
        for (int i = 0; i < count; i++) {
            if (pos >= writePos) {
                return null;
            }
            if (buf[pos] != '$') {
                throw new RespException("expected '$', got '" + (char) buf[pos] + "'");
            }
            int headerEnd = findCrlf(pos);
            if (headerEnd < 0) {
                return null;
            }
            int len = parseInt(pos + 1, headerEnd);
            if (len < 0 || len > MAX_BULK) {
                throw new RespException("invalid bulk length");
            }
            int dataStart = headerEnd + 2;
            if ((long) dataStart + len + 2 > writePos) {
                return null;
            }
            if (buf[dataStart + len] != '\r' || buf[dataStart + len + 1] != '\n') {
                throw new RespException("bulk string not terminated by CRLF");
            }
            args.add(Arrays.copyOfRange(buf, dataStart, dataStart + len));
            pos = dataStart + len + 2;
        }
        readPos = pos;
        return args;
    }

    private List<byte[]> parseInline() throws RespException {
        int nl = -1;
        for (int i = readPos; i < writePos; i++) {
            if (buf[i] == '\n') {
                nl = i;
                break;
            }
        }
        if (nl < 0) {
            if (writePos - readPos > MAX_LINE) {
                throw new RespException("too big inline request");
            }
            return null;
        }
        int end = nl > readPos && buf[nl - 1] == '\r' ? nl - 1 : nl;
        List<byte[]> args = new ArrayList<>();
        int i = readPos;
        while (i < end) {
            while (i < end && Character.isWhitespace(buf[i])) {
                i++;
            }
            int start = i;
            while (i < end && !Character.isWhitespace(buf[i])) {
                i++;
            }
            if (i > start) {
                args.add(Arrays.copyOfRange(buf, start, i));
            }
        }
        readPos = nl + 1;
        return args;
    }

    /** Index of the '\r' of the first CRLF at or after {@code from}, or -1 if not yet received. */
    private int findCrlf(int from) throws RespException {
        for (int i = from; i + 1 < writePos; i++) {
            if (buf[i] == '\r' && buf[i + 1] == '\n') {
                return i;
            }
        }
        if (writePos - from > MAX_LINE) {
            throw new RespException("too big request header");
        }
        return -1;
    }

    private int parseInt(int from, int to) throws RespException {
        if (from >= to) {
            throw new RespException("invalid length");
        }
        boolean negative = buf[from] == '-';
        long value = 0;
        for (int i = negative ? from + 1 : from; i < to; i++) {
            int d = buf[i] - '0';
            if (d < 0 || d > 9 || value > Integer.MAX_VALUE) {
                throw new RespException("invalid length");
            }
            value = value * 10 + d;
        }
        return (int) Math.max(Integer.MIN_VALUE, Math.min(Integer.MAX_VALUE, negative ? -value : value));
    }

    private void ensureWritable(int n) {
        if (writePos + n <= buf.length) {
            return;
        }
        int live = writePos - readPos;
        if (readPos > 0) {
            System.arraycopy(buf, readPos, buf, 0, live);
            readPos = 0;
            writePos = live;
        }
        if (writePos + n > buf.length) {
            buf = Arrays.copyOf(buf, Math.max(buf.length * 2, writePos + n));
        }
    }
}
