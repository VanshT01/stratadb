package io.stratadb.server;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import io.stratadb.storage.BlockCache;
import io.stratadb.storage.EngineStats;
import io.stratadb.storage.LsmEngine;

import java.io.Closeable;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadLocalRandom;
import java.util.stream.Collectors;

import static java.lang.System.Logger.Level.INFO;
import static java.nio.charset.StandardCharsets.UTF_8;

/**
 * Browser playground: a small HTTP server (JDK built-in, no dependencies) that serves an
 * interactive console and a live view of the engine's internals. Lets anyone try StrataDB from
 * a web page, which is how the hosted demo works on platforms that only expose HTTP.
 *
 * <ul>
 *   <li>{@code GET /} — the console page</li>
 *   <li>{@code POST /api/command} — body is a command line; reply is redis-cli formatted text</li>
 *   <li>{@code GET /api/stats} — engine metrics as JSON</li>
 *   <li>{@code POST /api/seed} — bulk-writes a batch of demo keys to trigger flushes and compactions</li>
 *   <li>{@code GET /health} — liveness probe</li>
 * </ul>
 */
public final class WebConsole implements Closeable {

    private static final System.Logger LOG = System.getLogger(WebConsole.class.getName());
    private static final int MAX_BODY_BYTES = 4096;
    private static final int SEED_KEYS = 5_000;
    /** Requests allowed per client IP per minute; a seed costs 10. */
    private static final int REQUESTS_PER_MINUTE = 120;

    private final LsmEngine engine;
    private final CommandHandler handler;
    private final HttpServer http;
    private final byte[] page;
    private final Map<String, long[]> rateWindows = new ConcurrentHashMap<>();

    public WebConsole(StrataServer server, LsmEngine engine, String host, int port) throws IOException {
        this.engine = engine;
        this.handler = server.handler();
        try (InputStream in = WebConsole.class.getResourceAsStream("/web/index.html")) {
            if (in == null) {
                throw new IOException("web console page missing from the jar");
            }
            this.page = in.readAllBytes();
        }
        http = HttpServer.create(new InetSocketAddress(host, port), 0);
        http.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
        http.createContext("/", this::index);
        http.createContext("/health", ex -> send(ex, 200, "text/plain", "ok"));
        http.createContext("/api/command", this::command);
        http.createContext("/api/stats", this::stats);
        http.createContext("/api/seed", this::seed);
    }

    public void start() {
        http.start();
        LOG.log(INFO, "Web console on http://localhost:{0,number,#}", port());
    }

    public int port() {
        return http.getAddress().getPort();
    }

    @Override
    public void close() {
        http.stop(0);
    }

    private void index(HttpExchange ex) throws IOException {
        if (!ex.getRequestURI().getPath().equals("/")) {
            send(ex, 404, "text/plain", "not found");
            return;
        }
        ex.getResponseHeaders().set("Content-Type", "text/html; charset=utf-8");
        ex.sendResponseHeaders(200, page.length);
        try (OutputStream out = ex.getResponseBody()) {
            out.write(page);
        }
    }

    private void command(HttpExchange ex) throws IOException {
        if (!requirePost(ex) || !allow(ex, 1)) {
            return;
        }
        byte[] body = ex.getRequestBody().readNBytes(MAX_BODY_BYTES + 1);
        if (body.length > MAX_BODY_BYTES) {
            send(ex, 413, "text/plain", "(error) command too long for the web console (4 KB max)");
            return;
        }
        List<byte[]> args = CliFormatter.tokenize(new String(body, UTF_8));
        if (args == null) {
            send(ex, 200, "text/plain", "(error) Invalid argument(s): unbalanced quotes");
            return;
        }
        if (args.isEmpty()) {
            send(ex, 200, "text/plain", "");
            return;
        }
        RespWriter out = new RespWriter();
        handler.execute(args, out);
        send(ex, 200, "text/plain", CliFormatter.format(out.toByteArray()));
    }

    private void seed(HttpExchange ex) throws IOException {
        if (!requirePost(ex) || !allow(ex, 10)) {
            return;
        }
        long start = System.nanoTime();
        ThreadLocalRandom rnd = ThreadLocalRandom.current();
        for (int i = 0; i < SEED_KEYS; i++) {
            String key = String.format("demo:item:%05d", i);
            String value = String.format(Locale.ROOT,
                    "{\"id\":%d,\"price\":%.2f,\"stock\":%d,\"tag\":\"%s\"}%s",
                    i, rnd.nextDouble(1, 500), rnd.nextInt(1000), Long.toHexString(rnd.nextLong()), " ".repeat(48));
            engine.put(key.getBytes(UTF_8), value.getBytes(UTF_8));
        }
        long ms = (System.nanoTime() - start) / 1_000_000;
        send(ex, 200, "text/plain", String.format(Locale.ROOT,
                "Wrote %,d keys (demo:item:00000 … demo:item:%05d) in %d ms", SEED_KEYS, SEED_KEYS - 1, ms));
    }

    private void stats(HttpExchange ex) throws IOException {
        EngineStats s = engine.stats();
        BlockCache cache = engine.blockCache();
        long lookups = cache.hits() + cache.misses();
        String tables = engine.tableSizes().stream().map(String::valueOf).collect(Collectors.joining(",", "[", "]"));
        String json = String.format(Locale.ROOT,
                "{\"memtableBytes\":%d,\"memtableLimit\":%d,\"sstables\":%s,\"diskBytes\":%d,\"writes\":%d,"
                        + "\"reads\":%d,\"flushes\":%d,\"compactions\":%d,\"bloomSkips\":%d,"
                        + "\"bloomFalsePositives\":%d,\"cacheHitRate\":%.1f,\"walSync\":\"%s\"}",
                engine.memtableBytes(), engine.options().memtableFlushBytes(), tables, engine.diskBytes(),
                s.writes(), s.reads(), s.flushes(), s.compactions(), s.bloomFilterSkips(),
                s.bloomFilterFalsePositives(), lookups == 0 ? 0.0 : 100.0 * cache.hits() / lookups,
                engine.options().walSyncMode().name().toLowerCase(Locale.ROOT));
        ex.getResponseHeaders().set("Cache-Control", "no-store");
        send(ex, 200, "application/json", json);
    }

    private static boolean requirePost(HttpExchange ex) throws IOException {
        if (!ex.getRequestMethod().equals("POST")) {
            send(ex, 405, "text/plain", "use POST");
            return false;
        }
        return true;
    }

    /** Fixed-window per-IP rate limit so a public demo can't be hammered. */
    private boolean allow(HttpExchange ex, int cost) throws IOException {
        String forwarded = ex.getRequestHeaders().getFirst("X-Forwarded-For");
        String ip = forwarded != null ? forwarded.split(",")[0].trim() : ex.getRemoteAddress().getAddress().getHostAddress();
        long minute = System.currentTimeMillis() / 60_000;
        if (rateWindows.size() > 10_000) {
            rateWindows.clear();
        }
        long[] window = rateWindows.compute(ip, (k, w) -> w == null || w[0] != minute ? new long[]{minute, 0} : w);
        synchronized (window) {
            if (window[1] + cost > REQUESTS_PER_MINUTE) {
                send(ex, 429, "text/plain", "(error) rate limit reached, try again in a minute");
                return false;
            }
            window[1] += cost;
        }
        return true;
    }

    private static void send(HttpExchange ex, int status, String type, String body) throws IOException {
        byte[] bytes = body.getBytes(UTF_8);
        ex.getResponseHeaders().set("Content-Type", type + "; charset=utf-8");
        ex.sendResponseHeaders(status, bytes.length == 0 ? -1 : bytes.length);
        try (OutputStream out = ex.getResponseBody()) {
            out.write(bytes);
        }
    }
}
