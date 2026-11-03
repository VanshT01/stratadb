package io.stratadb.server;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedSelectorException;
import java.nio.channels.SelectionKey;
import java.nio.channels.Selector;
import java.nio.channels.SocketChannel;
import java.util.Iterator;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;

import static java.lang.System.Logger.Level.DEBUG;
import static java.lang.System.Logger.Level.WARNING;

/**
 * One reactor thread multiplexing many connections over a {@link Selector}.
 *
 * <p>Each readable event drains the socket into the connection's {@link RespReader}, executes
 * every complete command (pipelining), and writes all replies with as few syscalls as possible.
 * If the socket's send buffer fills, the loop stops reading from that client and waits for
 * OP_WRITE — natural backpressure against clients that don't read their replies.
 */
final class EventLoop implements Runnable {

    private static final System.Logger LOG = System.getLogger(EventLoop.class.getName());
    /** Stop reading from a client whose unread replies exceed this. */
    private static final int MAX_PENDING_OUTPUT = 8 * 1024 * 1024;

    private static final class Connection {
        final SocketChannel channel;
        final RespReader reader = new RespReader();
        final RespWriter writer = new RespWriter();
        boolean closeAfterFlush;

        Connection(SocketChannel channel) {
            this.channel = channel;
        }
    }

    private final Selector selector;
    private final CommandHandler handler;
    private final ServerStats stats;
    private final Queue<SocketChannel> newConnections = new ConcurrentLinkedQueue<>();
    private final ByteBuffer readBuffer = ByteBuffer.allocateDirect(64 * 1024);
    private volatile boolean running = true;

    EventLoop(CommandHandler handler, ServerStats stats) throws IOException {
        this.selector = Selector.open();
        this.handler = handler;
        this.stats = stats;
    }

    /** Hands a freshly accepted connection to this loop. Thread-safe. */
    void register(SocketChannel channel) {
        newConnections.add(channel);
        selector.wakeup();
    }

    void shutdown() {
        running = false;
        selector.wakeup();
    }

    @Override
    public void run() {
        try {
            while (running) {
                selector.select();
                registerNewConnections();
                Iterator<SelectionKey> it = selector.selectedKeys().iterator();
                while (it.hasNext()) {
                    SelectionKey key = it.next();
                    it.remove();
                    try {
                        if (key.isValid() && key.isReadable()) {
                            onReadable(key);
                        }
                        if (key.isValid() && key.isWritable()) {
                            flush(key);
                        }
                    } catch (IOException e) {
                        LOG.log(DEBUG, "Connection error", e);
                        close(key);
                    }
                }
            }
        } catch (IOException | ClosedSelectorException e) {
            if (running) {
                LOG.log(WARNING, "Event loop crashed", e);
            }
        } finally {
            for (SelectionKey key : selector.keys()) {
                close(key);
            }
            try {
                selector.close();
            } catch (IOException ignored) {
                // shutting down
            }
        }
    }

    private void registerNewConnections() throws IOException {
        SocketChannel ch;
        while ((ch = newConnections.poll()) != null) {
            ch.configureBlocking(false);
            ch.register(selector, SelectionKey.OP_READ, new Connection(ch));
            stats.connectedClients.incrementAndGet();
        }
    }

    private void onReadable(SelectionKey key) throws IOException {
        Connection conn = (Connection) key.attachment();
        readBuffer.clear();
        int n = conn.channel.read(readBuffer);
        if (n < 0) {
            close(key);
            return;
        }
        readBuffer.flip();
        conn.reader.append(readBuffer);
        try {
            List<byte[]> command;
            while (!conn.closeAfterFlush && (command = conn.reader.next()) != null) {
                if (!command.isEmpty() && !handler.execute(command, conn.writer)) {
                    conn.closeAfterFlush = true;
                }
            }
        } catch (RespException e) {
            conn.writer.error("ERR Protocol error: " + e.getMessage());
            conn.closeAfterFlush = true;
        }
        flush(key);
    }

    private void flush(SelectionKey key) throws IOException {
        Connection conn = (Connection) key.attachment();
        while (conn.writer.hasPending()) {
            int written = conn.channel.write(conn.writer.pending());
            if (written == 0) {
                break;
            }
            conn.writer.advance(written);
        }
        if (conn.writer.hasPending()) {
            // Socket buffer is full: wait for OP_WRITE, and stop reading if the client is far behind.
            int ops = SelectionKey.OP_WRITE;
            if (conn.writer.pendingBytes() < MAX_PENDING_OUTPUT && !conn.closeAfterFlush) {
                ops |= SelectionKey.OP_READ;
            }
            key.interestOps(ops);
        } else if (conn.closeAfterFlush) {
            close(key);
        } else {
            key.interestOps(SelectionKey.OP_READ);
        }
    }

    private void close(SelectionKey key) {
        key.cancel();
        if (key.attachment() instanceof Connection conn && conn.channel.isOpen()) {
            try {
                conn.channel.close();
            } catch (IOException ignored) {
                // already closing
            }
            stats.connectedClients.decrementAndGet();
        }
    }
}
