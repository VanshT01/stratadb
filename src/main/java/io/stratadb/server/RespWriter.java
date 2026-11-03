package io.stratadb.server;

import java.nio.ByteBuffer;
import java.util.Arrays;

import static java.nio.charset.StandardCharsets.UTF_8;

/**
 * Accumulates RESP2 replies for one connection. Replies to pipelined commands are batched and
 * written to the socket together, turning N small writes into one syscall.
 */
public final class RespWriter {

    private static final byte[] CRLF = {'\r', '\n'};
    private static final byte[] NULL_BULK = "$-1\r\n".getBytes(UTF_8);
    private static final byte[] OK = "+OK\r\n".getBytes(UTF_8);

    private byte[] buf = new byte[4096];
    private int size;
    private int flushed;

    public RespWriter ok() {
        return raw(OK);
    }

    public RespWriter simple(String s) {
        return raw('+').raw(s.getBytes(UTF_8)).raw(CRLF);
    }

    /** Writes an error reply. By convention the message starts with an error code such as ERR. */
    public RespWriter error(String message) {
        return raw('-').raw(message.replace('\r', ' ').replace('\n', ' ').getBytes(UTF_8)).raw(CRLF);
    }

    public RespWriter integer(long n) {
        return raw(':').raw(Long.toString(n).getBytes(UTF_8)).raw(CRLF);
    }

    public RespWriter bulk(byte[] data) {
        if (data == null) {
            return raw(NULL_BULK);
        }
        return raw('$').raw(Integer.toString(data.length).getBytes(UTF_8)).raw(CRLF).raw(data).raw(CRLF);
    }

    public RespWriter bulk(String s) {
        return bulk(s == null ? null : s.getBytes(UTF_8));
    }

    public RespWriter arrayHeader(int count) {
        return raw('*').raw(Integer.toString(count).getBytes(UTF_8)).raw(CRLF);
    }

    boolean hasPending() {
        return flushed < size;
    }

    /** A view of bytes not yet written to the socket. */
    ByteBuffer pending() {
        return ByteBuffer.wrap(buf, flushed, size - flushed);
    }

    void advance(int written) {
        flushed += written;
        if (flushed == size) {
            flushed = size = 0;
        }
    }

    int pendingBytes() {
        return size - flushed;
    }

    /** Test helper: everything written so far. */
    byte[] toByteArray() {
        return Arrays.copyOfRange(buf, flushed, size);
    }

    private RespWriter raw(char c) {
        ensure(1);
        buf[size++] = (byte) c;
        return this;
    }

    private RespWriter raw(byte[] b) {
        ensure(b.length);
        System.arraycopy(b, 0, buf, size, b.length);
        size += b.length;
        return this;
    }

    private void ensure(int n) {
        if (size + n > buf.length) {
            buf = Arrays.copyOf(buf, Math.max(buf.length * 2, size + n));
        }
    }
}
