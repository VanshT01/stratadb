package io.stratadb.bench;

import io.stratadb.client.RespClient;
import io.stratadb.server.StrataServer;
import io.stratadb.storage.EngineOptions;
import io.stratadb.storage.LsmEngine;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadLocalRandom;
import java.util.stream.Stream;

/**
 * Closed-loop load generator. Each client runs on a virtual thread and issues a mix of SET and GET
 * over a fixed keyspace, recording per-request latency for percentile reporting.
 *
 * <pre>
 *   java -cp stratadb.jar io.stratadb.bench.Benchmark --embedded
 *   java -cp stratadb.jar io.stratadb.bench.Benchmark --port 6380 --clients 64 --requests 1000000
 * </pre>
 */
public final class Benchmark {

    private String host = "127.0.0.1";
    private int port = 6380;
    private int clients = 50;
    private int requests = 500_000;
    private int keyspace = 100_000;
    private int valueSize = 100;
    private double readRatio = 0.5;
    private int pipeline = 1;
    private boolean embedded;

    public static void main(String[] args) throws Exception {
        System.setProperty("java.util.logging.SimpleFormatter.format", "%1$tT.%1$tL %4$-7s %3$s - %5$s%6$s%n");
        Benchmark b = new Benchmark();
        for (int i = 0; i < args.length; i++) {
            switch (args[i]) {
                case "--host" -> b.host = args[++i];
                case "--port" -> b.port = Integer.parseInt(args[++i]);
                case "--clients" -> b.clients = Integer.parseInt(args[++i]);
                case "--requests" -> b.requests = Integer.parseInt(args[++i]);
                case "--keyspace" -> b.keyspace = Integer.parseInt(args[++i]);
                case "--value-size" -> b.valueSize = Integer.parseInt(args[++i]);
                case "--read-ratio" -> b.readRatio = Double.parseDouble(args[++i]);
                case "--pipeline" -> b.pipeline = Integer.parseInt(args[++i]);
                case "--embedded" -> b.embedded = true;
                default -> {
                    System.err.println("unknown option " + args[i]);
                    System.exit(2);
                }
            }
        }
        b.run();
    }

    private void run() throws Exception {
        if (!embedded) {
            report(runLoad());
            return;
        }
        Path dir = Files.createTempDirectory("stratadb-bench");
        try (LsmEngine engine = LsmEngine.open(dir, EngineOptions.defaults());
             StrataServer server = new StrataServer(engine, "127.0.0.1", 0,
                     Runtime.getRuntime().availableProcessors(), 10_000)) {
            server.start();
            port = server.port();
            report(runLoad());
            System.out.printf(Locale.ROOT, "engine: %d SSTables, %d flushes, %d compactions, %,d bloom-filter skips%n",
                    engine.tableCount(), engine.stats().flushes(), engine.stats().compactions(),
                    engine.stats().bloomFilterSkips());
        } finally {
            try (Stream<Path> files = Files.walk(dir)) {
                files.sorted(Comparator.reverseOrder()).forEach(p -> p.toFile().delete());
            }
        }
    }

    private record Result(long[] latenciesNanos, long elapsedNanos, long errors) {
    }

    private Result runLoad() throws Exception {
        System.out.printf(Locale.ROOT,
                "StrataDB benchmark: %,d requests, %d clients, pipeline %d, %d-byte values, %.0f%% reads, %,d keys%n",
                requests, clients, pipeline, valueSize, readRatio * 100, keyspace);
        String value = "x".repeat(valueSize);
        int perClient = requests / clients;

        // Preload so GETs hit real data.
        try (RespClient c = new RespClient(host, port)) {
            for (int i = 0; i < keyspace; i++) {
                c.send("SET", key(i), value);
                if (i % 1000 == 999) {
                    c.flush();
                    for (int j = 0; j < 1000; j++) {
                        c.readReply();
                    }
                }
            }
            c.flush();
            for (int j = 0; j < keyspace % 1000; j++) {
                c.readReply();
            }
        }

        long start = System.nanoTime();
        List<Future<long[]>> futures = new ArrayList<>();
        long[] errors = new long[1];
        try (ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int c = 0; c < clients; c++) {
                futures.add(pool.submit(() -> {
                    long[] lat = new long[perClient / pipeline];
                    ThreadLocalRandom rnd = ThreadLocalRandom.current();
                    try (RespClient client = new RespClient(host, port)) {
                        for (int i = 0; i < lat.length; i++) {
                            long t0 = System.nanoTime();
                            for (int p = 0; p < pipeline; p++) {
                                String k = key(rnd.nextInt(keyspace));
                                if (rnd.nextDouble() < readRatio) {
                                    client.send("GET", k);
                                } else {
                                    client.send("SET", k, value);
                                }
                            }
                            client.flush();
                            for (int p = 0; p < pipeline; p++) {
                                if (client.readReply() instanceof RespClient.RespError) {
                                    synchronized (errors) {
                                        errors[0]++;
                                    }
                                }
                            }
                            lat[i] = System.nanoTime() - t0;
                        }
                    }
                    return lat;
                }));
            }
        }
        long elapsed = System.nanoTime() - start;
        long[] all = futures.stream().flatMapToLong(f -> {
            try {
                return Arrays.stream(f.get());
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
        }).toArray();
        return new Result(all, elapsed, errors[0]);
    }

    private void report(Result r) {
        long[] lat = r.latenciesNanos();
        Arrays.sort(lat);
        long ops = (long) lat.length * pipeline;
        double seconds = r.elapsedNanos() / 1e9;
        System.out.printf(Locale.ROOT, "%n  throughput : %,.0f ops/sec (%,d ops in %.2fs, %d errors)%n",
                ops / seconds, ops, seconds, r.errors());
        String unit = pipeline > 1 ? "per pipelined batch" : "per request";
        System.out.printf(Locale.ROOT, "  latency    : p50 %s | p95 %s | p99 %s | p99.9 %s | max %s  (%s)%n%n",
                micros(percentile(lat, 50)), micros(percentile(lat, 95)), micros(percentile(lat, 99)),
                micros(percentile(lat, 99.9)), micros(lat[lat.length - 1]), unit);
    }

    private static long percentile(long[] sorted, double p) {
        int idx = (int) Math.ceil(p / 100.0 * sorted.length) - 1;
        return sorted[Math.max(0, Math.min(sorted.length - 1, idx))];
    }

    private static String micros(long nanos) {
        return nanos >= 1_000_000
                ? String.format(Locale.ROOT, "%.2fms", nanos / 1e6)
                : String.format(Locale.ROOT, "%dµs", nanos / 1000);
    }

    private static String key(int i) {
        return String.format("key:%08d", i);
    }
}
