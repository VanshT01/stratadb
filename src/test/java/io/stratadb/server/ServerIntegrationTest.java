package io.stratadb.server;

import io.stratadb.client.RespClient;
import io.stratadb.client.RespClient.RespError;
import io.stratadb.storage.EngineOptions;
import io.stratadb.storage.LsmEngine;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** End-to-end tests over real TCP sockets against a server on an ephemeral port. */
class ServerIntegrationTest {

    @TempDir
    java.nio.file.Path dir;

    private LsmEngine engine;
    private StrataServer server;
    private RespClient client;

    @BeforeEach
    void start() throws IOException {
        engine = LsmEngine.open(dir, EngineOptions.defaults().withMemtableFlushBytes(64 * 1024));
        server = new StrataServer(engine, "127.0.0.1", 0, 4, 1_000);
        server.start();
        client = new RespClient("127.0.0.1", server.port());
    }

    @AfterEach
    void stop() throws IOException {
        client.close();
        server.close();
        engine.close();
    }

    @Test
    void stringCommands() throws IOException {
        assertEquals("PONG", client.call("PING"));
        assertEquals("OK", client.call("SET", "greeting", "hello world"));
        assertEquals("hello world", client.call("GET", "greeting"));
        assertNull(client.call("GET", "missing"));
        assertEquals(1L, client.call("EXISTS", "greeting"));
        assertEquals(1L, client.call("DEL", "greeting", "missing"));
        assertNull(client.call("GET", "greeting"));
    }

    @Test
    void setOptions() throws IOException {
        assertEquals("OK", client.call("SET", "k", "v1", "NX"));
        assertNull(client.call("SET", "k", "v2", "NX"));
        assertEquals("v1", client.call("SET", "k", "v3", "XX", "GET"));
        assertNull(client.call("SET", "other", "v", "XX"));
        assertEquals("v3", client.call("GET", "k"));
        assertInstanceOf(RespError.class, client.call("SET", "k", "v", "NX", "XX"));
    }

    @Test
    void counters() throws IOException {
        assertEquals(1L, client.call("INCR", "n"));
        assertEquals(11L, client.call("INCRBY", "n", "10"));
        assertEquals(10L, client.call("DECR", "n"));
        client.call("SET", "s", "not-a-number");
        RespError err = (RespError) client.call("INCR", "s");
        assertTrue(err.message().startsWith("ERR value is not an integer"));
        client.call("SET", "max", Long.toString(Long.MAX_VALUE));
        assertTrue(((RespError) client.call("INCR", "max")).message().contains("overflow"));
    }

    @Test
    void expiry() throws Exception {
        client.call("SET", "session", "abc", "PX", "100");
        long pttl = (Long) client.call("PTTL", "session");
        assertTrue(pttl > 0 && pttl <= 100);
        assertEquals(-2L, client.call("TTL", "missing"));
        client.call("SET", "forever", "x");
        assertEquals(-1L, client.call("TTL", "forever"));
        assertEquals(1L, client.call("EXPIRE", "forever", "100"));
        assertEquals(1L, client.call("PERSIST", "forever"));
        assertEquals(-1L, client.call("TTL", "forever"));
        Thread.sleep(150);
        assertNull(client.call("GET", "session"));
        assertEquals(-2L, client.call("TTL", "session"));
    }

    @Test
    void keysRangeAndMultiKeyCommands() throws IOException {
        assertEquals("OK", client.call("MSET", "user:1", "ann", "user:2", "bob", "user:3", "cat", "order:1", "x"));
        assertEquals(List.of("ann", "bob", "x"), client.call("MGET", "user:1", "user:2", "order:1"));
        assertEquals(List.of("user:1", "user:2", "user:3"), client.call("KEYS", "user:*"));
        assertEquals(List.of("user:2", "bob", "user:3", "cat"), client.call("RANGE", "user:2", "+"));
        assertEquals(List.of("order:1", "x"), client.call("RANGE", "-", "+", "LIMIT", "1"));
        assertEquals(4L, client.call("DBSIZE"));
    }

    @Test
    void errorsDoNotKillTheConnection() throws IOException {
        assertTrue(((RespError) client.call("NOPE")).message().startsWith("ERR unknown command"));
        assertTrue(((RespError) client.call("GET")).message().contains("wrong number of arguments"));
        assertEquals("PONG", client.call("PING"));
    }

    @Test
    void pipelinedCommandsAreAnsweredInOrder() throws IOException {
        int n = 10_000;
        for (int i = 0; i < n; i++) {
            client.send("SET", "p" + i, "v" + i);
            client.send("GET", "p" + i);
        }
        client.flush();
        for (int i = 0; i < n; i++) {
            assertEquals("OK", client.readReply());
            assertEquals("v" + i, client.readReply());
        }
    }

    @Test
    void concurrentClientsIncrementAtomically() throws Exception {
        int clients = 16;
        int perClient = 250;
        try (ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<?>> futures = new ArrayList<>();
            for (int c = 0; c < clients; c++) {
                futures.add(pool.submit(() -> {
                    try (RespClient rc = new RespClient("127.0.0.1", server.port())) {
                        for (int i = 0; i < perClient; i++) {
                            rc.call("INCR", "hits");
                        }
                    }
                    return null;
                }));
            }
            for (Future<?> f : futures) {
                f.get();
            }
        }
        assertEquals(String.valueOf(clients * perClient), client.call("GET", "hits"));
    }

    @Test
    void dataSurvivesServerRestart() throws IOException {
        client.call("SET", "durable", "yes");
        client.close();
        server.close();
        engine.close();

        engine = LsmEngine.open(dir, EngineOptions.defaults());
        server = new StrataServer(engine, "127.0.0.1", 0, 2, 100);
        server.start();
        client = new RespClient("127.0.0.1", server.port());
        assertEquals("yes", client.call("GET", "durable"));
    }

    @Test
    void infoReportsStorageMetrics() throws IOException {
        String info = (String) client.call("INFO");
        assertTrue(info.contains("sstable_count:"));
        assertTrue(info.contains("block_cache_hit_rate:"));
    }
}
