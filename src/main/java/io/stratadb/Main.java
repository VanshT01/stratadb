package io.stratadb;

import io.stratadb.server.StrataServer;
import io.stratadb.server.WebConsole;
import io.stratadb.storage.EngineOptions;
import io.stratadb.storage.LsmEngine;

import java.nio.file.Path;
import java.util.Locale;
import java.util.concurrent.CountDownLatch;

/** Command-line entry point: {@code java -jar stratadb.jar [--port 6380] [--dir ./data] ...} */
public final class Main {

    private Main() {
    }

    public static void main(String[] args) throws Exception {
        System.setProperty("java.util.logging.SimpleFormatter.format", "%1$tT.%1$tL %4$-7s %3$s - %5$s%6$s%n");

        String host = "0.0.0.0";
        int port = 6380;
        int httpPort = -1;
        Path dir = Path.of("data");
        int ioThreads = Runtime.getRuntime().availableProcessors();
        EngineOptions options = EngineOptions.defaults();

        for (int i = 0; i < args.length; i++) {
            switch (args[i]) {
                case "--host" -> host = args[++i];
                case "--port" -> port = Integer.parseInt(args[++i]);
                case "--http-port" -> httpPort = Integer.parseInt(args[++i]);
                case "--dir" -> dir = Path.of(args[++i]);
                case "--io-threads" -> ioThreads = Integer.parseInt(args[++i]);
                case "--memtable-mb" -> options = options.withMemtableFlushBytes(Long.parseLong(args[++i]) << 20);
                case "--cache-mb" -> options = options.withBlockCacheBytes(Long.parseLong(args[++i]) << 20);
                case "--wal-sync" -> options = options.withWalSyncMode(
                        EngineOptions.WalSyncMode.valueOf(args[++i].toUpperCase(Locale.ROOT)));
                case "-h", "--help" -> {
                    usage();
                    return;
                }
                default -> {
                    System.err.println("Unknown option: " + args[i]);
                    usage();
                    System.exit(2);
                }
            }
        }

        System.out.println("""
                   _____ __             __        ____  ____
                  / ___// /__________ _/ /_____ _/ __ \\/ __ )
                  \\__ \\/ __/ ___/ __ `/ __/ __ `/ / / / __  |
                 ___/ / /_/ /  / /_/ / /_/ /_/ / /_/ / /_/ /
                /____/\\__/_/   \\__,_/\\__/\\__,_/_____/_____/   LSM-tree KV store · RESP compatible
                """);

        LsmEngine engine = LsmEngine.open(dir, options);
        StrataServer server = new StrataServer(engine, host, port, ioThreads, 10_000);
        server.start();
        WebConsole console = null;
        if (httpPort >= 0) {
            console = new WebConsole(server, engine, host, httpPort);
            console.start();
        }
        System.out.printf("Ready. Data dir: %s. Try: redis-cli -p %d%n", dir.toAbsolutePath(), server.port());
        if (console != null) {
            System.out.printf("Web console: http://localhost:%d%n", console.port());
        }
        WebConsole webConsole = console;

        CountDownLatch stopped = new CountDownLatch(1);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.out.println("Shutting down...");
            try {
                if (webConsole != null) {
                    webConsole.close();
                }
                server.close();
                engine.close();
            } catch (Exception e) {
                e.printStackTrace();
            }
            stopped.countDown();
        }));
        stopped.await();
    }

    private static void usage() {
        System.out.println("""
                Usage: java -jar stratadb.jar [options]
                  --host <addr>          bind address (default 0.0.0.0)
                  --port <n>             TCP port (default 6380)
                  --http-port <n>        also serve the browser console on this port (default: off)
                  --dir <path>           data directory (default ./data)
                  --io-threads <n>       event-loop threads (default: CPU count)
                  --memtable-mb <n>      memtable flush threshold (default 4)
                  --cache-mb <n>         block cache size (default 32)
                  --wal-sync <mode>      always | batched | none (default batched)
                """);
    }
}
