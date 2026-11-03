package io.stratadb.server;

import io.stratadb.storage.EngineOptions;
import io.stratadb.storage.LsmEngine;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.util.List;

import static io.stratadb.storage.Bytes.str;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class WebConsoleTest {

    @TempDir
    Path dir;

    @Test
    void tokenizerHandlesQuotesAndEscapes() {
        List<byte[]> args = CliFormatter.tokenize("SET  greeting \"hello \\\"world\\\"\" 'it''s'");
        assertEquals(List.of("SET", "greeting", "hello \"world\"", "its"), args.stream().map(b -> str(b)).toList());
        assertNull(CliFormatter.tokenize("SET k \"unterminated"));
    }

    @Test
    void formatsRepliesLikeRedisCli() {
        assertEquals("OK", CliFormatter.format("+OK\r\n".getBytes()));
        assertEquals("(integer) 3", CliFormatter.format(":3\r\n".getBytes()));
        assertEquals("(nil)", CliFormatter.format("$-1\r\n".getBytes()));
        assertEquals("\"hi\"", CliFormatter.format("$2\r\nhi\r\n".getBytes()));
        assertEquals("1) \"a\"\n2) (nil)", CliFormatter.format("*2\r\n$1\r\na\r\n$-1\r\n".getBytes()));
        assertEquals("(empty array)", CliFormatter.format("*0\r\n".getBytes()));
    }

    @Test
    void servesCommandsStatsAndPageOverHttp() throws Exception {
        try (LsmEngine engine = LsmEngine.open(dir, EngineOptions.defaults());
             StrataServer server = new StrataServer(engine, "127.0.0.1", 0, 1, 10)) {
            server.start();
            WebConsole console = new WebConsole(server, engine, "127.0.0.1", 0);
            console.start();
            try {
                HttpClient http = HttpClient.newHttpClient();
                String base = "http://127.0.0.1:" + console.port();
                assertEquals("OK", post(http, base + "/api/command", "SET user:1 \"Ada Lovelace\""));
                assertEquals("\"Ada Lovelace\"", post(http, base + "/api/command", "GET user:1"));
                assertTrue(post(http, base + "/api/seed", "").startsWith("Wrote 5,000 keys"));
                assertEquals("(integer) 5001", post(http, base + "/api/command", "DBSIZE"));

                String stats = http.send(HttpRequest.newBuilder(URI.create(base + "/api/stats")).build(),
                        HttpResponse.BodyHandlers.ofString()).body();
                assertTrue(stats.contains("\"sstables\":["), stats);
                HttpResponse<String> page = http.send(HttpRequest.newBuilder(URI.create(base + "/")).build(),
                        HttpResponse.BodyHandlers.ofString());
                assertEquals(200, page.statusCode());
                assertTrue(page.body().contains("StrataDB Playground"));
            } finally {
                console.close();
            }
        }
    }

    private static String post(HttpClient http, String url, String body) throws Exception {
        return http.send(HttpRequest.newBuilder(URI.create(url)).POST(HttpRequest.BodyPublishers.ofString(body)).build(),
                HttpResponse.BodyHandlers.ofString()).body();
    }
}
