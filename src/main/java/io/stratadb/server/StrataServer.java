package io.stratadb.server;

import io.stratadb.storage.LsmEngine;

import java.io.Closeable;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.StandardSocketOptions;
import java.nio.channels.AsynchronousCloseException;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.util.ArrayList;
import java.util.List;

import static java.lang.System.Logger.Level.INFO;
import static java.lang.System.Logger.Level.WARNING;

/**
 * A multi-reactor TCP server speaking the Redis wire protocol (RESP2).
 *
 * <p>An acceptor thread hands new connections round-robin to N {@link EventLoop}s (one per core
 * by default), the same architecture as Netty's boss/worker groups. Each connection is owned by
 * exactly one loop for its lifetime, so per-connection state needs no locking.
 */
public final class StrataServer implements Closeable {

    private static final System.Logger LOG = System.getLogger(StrataServer.class.getName());

    private final LsmEngine engine;
    private final String host;
    private final int requestedPort;
    private final int ioThreads;
    private final int maxClients;
    private final ServerStats stats = new ServerStats();
    private final CommandHandler handler;
    private final List<EventLoop> loops = new ArrayList<>();
    private final List<Thread> threads = new ArrayList<>();
    private ServerSocketChannel serverChannel;
    private volatile boolean running;

    public StrataServer(LsmEngine engine, String host, int port, int ioThreads, int maxClients) {
        this.engine = engine;
        this.host = host;
        this.requestedPort = port;
        this.ioThreads = ioThreads;
        this.maxClients = maxClients;
        this.handler = new CommandHandler(engine, stats);
    }

    public StrataServer(LsmEngine engine, int port) {
        this(engine, "0.0.0.0", port, Runtime.getRuntime().availableProcessors(), 10_000);
    }

    public synchronized void start() throws IOException {
        serverChannel = ServerSocketChannel.open();
        serverChannel.setOption(StandardSocketOptions.SO_REUSEADDR, true);
        serverChannel.bind(new InetSocketAddress(host, requestedPort), 1024);
        for (int i = 0; i < ioThreads; i++) {
            EventLoop loop = new EventLoop(handler, stats);
            loops.add(loop);
            threads.add(startThread(loop, "strata-io-" + i));
        }
        running = true;
        threads.add(startThread(this::acceptLoop, "strata-acceptor"));
        LOG.log(INFO, "Listening on {0}:{1,number,#} with {2} I/O threads", host, port(), ioThreads);
    }

    /** The bound port (useful when started on port 0). */
    public int port() {
        return serverChannel.socket().getLocalPort();
    }

    CommandHandler handler() {
        return handler;
    }

    private void acceptLoop() {
        int next = 0;
        while (running) {
            try {
                SocketChannel client = serverChannel.accept();
                if (stats.connectedClients.get() >= maxClients) {
                    stats.rejectedConnections.increment();
                    client.close();
                    continue;
                }
                client.setOption(StandardSocketOptions.TCP_NODELAY, true);
                stats.totalConnections.increment();
                loops.get(next).register(client);
                next = (next + 1) % loops.size();
            } catch (AsynchronousCloseException e) {
                return;
            } catch (IOException e) {
                if (running) {
                    LOG.log(WARNING, "accept failed", e);
                }
            }
        }
    }

    @Override
    public synchronized void close() throws IOException {
        if (!running) {
            return;
        }
        running = false;
        serverChannel.close();
        loops.forEach(EventLoop::shutdown);
        for (Thread t : threads) {
            try {
                t.join(5_000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
        }
    }

    private static Thread startThread(Runnable r, String name) {
        Thread t = new Thread(r, name);
        t.setDaemon(true);
        t.start();
        return t;
    }
}
