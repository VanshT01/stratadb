package io.stratadb.server;

import io.stratadb.storage.Bytes;
import io.stratadb.storage.KeyValue;
import io.stratadb.storage.LsmEngine;
import io.stratadb.storage.Value;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

import static java.lang.System.Logger.Level.ERROR;
import static java.lang.System.Logger.Level.INFO;
import static java.nio.charset.StandardCharsets.US_ASCII;

/**
 * Executes Redis-protocol commands against the storage engine.
 *
 * <p>Read-modify-write commands (INCR, SET NX/XX, EXPIRE, DEL...) go through
 * {@link LsmEngine#update}, which is atomic, so they are safe even though connections are served
 * by several event-loop threads in parallel.
 */
final class CommandHandler {

    private static final System.Logger LOG = System.getLogger(CommandHandler.class.getName());
    static final String VERSION = "1.0.0";

    /** Thrown inside handlers to reply with an error and continue serving the connection. */
    static final class CommandException extends RuntimeException {
        CommandException(String message) {
            super(message, null, false, false);
        }
    }

    private final LsmEngine engine;
    private final ServerStats stats;

    CommandHandler(LsmEngine engine, ServerStats stats) {
        this.engine = engine;
        this.stats = stats;
    }

    /**
     * Runs one command, appending its reply to {@code out}.
     *
     * @return false if the connection should be closed after the reply is flushed
     */
    boolean execute(List<byte[]> args, RespWriter out) {
        stats.totalCommands.increment();
        String name = new String(args.get(0), US_ASCII).toUpperCase(Locale.ROOT);
        try {
            switch (name) {
                case "PING" -> ping(args, out);
                case "ECHO" -> out.bulk(arg(args, 1, 2, 2));
                case "GET" -> out.bulk(engine.get(arg(args, 1, 2, 2)));
                case "SET" -> set(args, out);
                case "SETNX" -> setnx(args, out);
                case "DEL", "UNLINK" -> del(args, out);
                case "EXISTS" -> exists(args, out);
                case "MGET" -> mget(args, out);
                case "MSET" -> mset(args, out);
                case "INCR" -> incrBy(args, out, 2, 1);
                case "DECR" -> incrBy(args, out, 2, -1);
                case "INCRBY" -> incrBy(args, out, 3, parseLong(arg(args, 2, 3, 3)));
                case "DECRBY" -> incrBy(args, out, 3, Math.negateExact(parseLong(arg(args, 2, 3, 3))));
                case "EXPIRE" -> expire(args, out, 1000);
                case "PEXPIRE" -> expire(args, out, 1);
                case "TTL" -> ttl(args, out, true);
                case "PTTL" -> ttl(args, out, false);
                case "PERSIST" -> persist(args, out);
                case "KEYS" -> keys(args, out);
                case "RANGE" -> range(args, out);
                case "DBSIZE" -> out.integer(engine.count());
                case "INFO" -> out.bulk(info());
                case "COMPACT" -> compact(out);
                case "FLUSHMEM" -> {
                    engine.flush();
                    out.ok();
                }
                case "SELECT" -> {
                    if (!"0".equals(Bytes.str(arg(args, 1, 2, 2)))) {
                        throw new CommandException("ERR DB index is out of range");
                    }
                    out.ok();
                }
                // Handshake commands sent by redis-cli / redis-benchmark / client libraries.
                case "COMMAND", "CONFIG" -> out.arrayHeader(0);
                case "CLIENT" -> out.ok();
                case "HELLO" -> out.error("NOPROTO this server only speaks RESP2");
                case "QUIT" -> {
                    out.ok();
                    return false;
                }
                default -> out.error("ERR unknown command '" + name.toLowerCase(Locale.ROOT) + "'");
            }
        } catch (CommandException e) {
            out.error(e.getMessage());
        } catch (ArithmeticException e) {
            out.error("ERR increment or decrement would overflow");
        } catch (IOException | RuntimeException e) {
            LOG.log(ERROR, "Command " + name + " failed", e);
            out.error("ERR internal error: " + e.getMessage());
        }
        return true;
    }

    private void ping(List<byte[]> args, RespWriter out) {
        checkArity(args, 1, 2);
        if (args.size() == 2) {
            out.bulk(args.get(1));
        } else {
            out.simple("PONG");
        }
    }

    /** SET key value [NX|XX] [GET] [EX seconds | PX millis | KEEPTTL] */
    private void set(List<byte[]> args, RespWriter out) throws IOException {
        checkArity(args, 3, Integer.MAX_VALUE);
        byte[] key = args.get(1);
        byte[] value = args.get(2);
        boolean nx = false;
        boolean xx = false;
        boolean get = false;
        boolean keepTtl = false;
        long expiresAt = Value.NO_EXPIRY;
        for (int i = 3; i < args.size(); i++) {
            String opt = Bytes.str(args.get(i)).toUpperCase(Locale.ROOT);
            switch (opt) {
                case "NX" -> nx = true;
                case "XX" -> xx = true;
                case "GET" -> get = true;
                case "KEEPTTL" -> keepTtl = true;
                case "EX", "PX" -> {
                    if (i + 1 >= args.size() || expiresAt != Value.NO_EXPIRY) {
                        throw new CommandException("ERR syntax error");
                    }
                    long n = parseLong(args.get(++i));
                    if (n <= 0) {
                        throw new CommandException("ERR invalid expire time in 'set' command");
                    }
                    expiresAt = System.currentTimeMillis() + Math.multiplyExact(n, opt.equals("EX") ? 1000L : 1L);
                }
                default -> throw new CommandException("ERR syntax error");
            }
        }
        if ((nx && xx) || (keepTtl && expiresAt != Value.NO_EXPIRY)) {
            throw new CommandException("ERR syntax error");
        }
        final boolean onlyIfAbsent = nx;
        final boolean onlyIfPresent = xx;
        final boolean keep = keepTtl;
        final long expiry = expiresAt;
        Value[] previous = new Value[1];
        boolean[] written = new boolean[1];
        engine.update(key, cur -> {
            previous[0] = cur;
            if ((onlyIfAbsent && cur != null) || (onlyIfPresent && cur == null)) {
                return null;
            }
            written[0] = true;
            return new Value(value, keep && cur != null ? cur.expiresAt() : expiry);
        });
        if (get) {
            out.bulk(previous[0] == null ? null : previous[0].data());
        } else if (written[0]) {
            out.ok();
        } else {
            out.bulk((byte[]) null);
        }
    }

    private void setnx(List<byte[]> args, RespWriter out) throws IOException {
        checkArity(args, 3, 3);
        boolean[] written = new boolean[1];
        engine.update(args.get(1), cur -> {
            if (cur != null) {
                return null;
            }
            written[0] = true;
            return Value.of(args.get(2));
        });
        out.integer(written[0] ? 1 : 0);
    }

    private void del(List<byte[]> args, RespWriter out) throws IOException {
        checkArity(args, 2, Integer.MAX_VALUE);
        int deleted = 0;
        for (int i = 1; i < args.size(); i++) {
            boolean[] existed = new boolean[1];
            engine.update(args.get(i), cur -> {
                existed[0] = cur != null;
                return cur == null ? null : Value.tombstone();
            });
            if (existed[0]) {
                deleted++;
            }
        }
        out.integer(deleted);
    }

    private void exists(List<byte[]> args, RespWriter out) throws IOException {
        checkArity(args, 2, Integer.MAX_VALUE);
        int n = 0;
        for (int i = 1; i < args.size(); i++) {
            if (engine.getValue(args.get(i)) != null) {
                n++;
            }
        }
        out.integer(n);
    }

    private void mget(List<byte[]> args, RespWriter out) throws IOException {
        checkArity(args, 2, Integer.MAX_VALUE);
        List<byte[]> values = new ArrayList<>(args.size() - 1);
        for (int i = 1; i < args.size(); i++) {
            values.add(engine.get(args.get(i)));
        }
        out.arrayHeader(values.size());
        values.forEach(out::bulk);
    }

    private void mset(List<byte[]> args, RespWriter out) throws IOException {
        if (args.size() < 3 || args.size() % 2 == 0) {
            throw wrongArity(args);
        }
        for (int i = 1; i < args.size(); i += 2) {
            engine.put(args.get(i), args.get(i + 1));
        }
        out.ok();
    }

    private void incrBy(List<byte[]> args, RespWriter out, int arity, long delta) throws IOException {
        checkArity(args, arity, arity);
        long[] result = new long[1];
        engine.update(args.get(1), cur -> {
            long current = cur == null ? 0 : parseLong(cur.data());
            result[0] = Math.addExact(current, delta);
            return new Value(Long.toString(result[0]).getBytes(US_ASCII), cur == null ? Value.NO_EXPIRY : cur.expiresAt());
        });
        out.integer(result[0]);
    }

    private void expire(List<byte[]> args, RespWriter out, long unitMillis) throws IOException {
        checkArity(args, 3, 3);
        long ttlMillis = Math.multiplyExact(parseLong(args.get(2)), unitMillis);
        boolean[] existed = new boolean[1];
        engine.update(args.get(1), cur -> {
            if (cur == null) {
                return null;
            }
            existed[0] = true;
            // A non-positive TTL deletes the key immediately, as in Redis.
            return ttlMillis <= 0 ? Value.tombstone() : new Value(cur.data(), System.currentTimeMillis() + ttlMillis);
        });
        out.integer(existed[0] ? 1 : 0);
    }

    private void ttl(List<byte[]> args, RespWriter out, boolean seconds) throws IOException {
        Value v = engine.getValue(arg(args, 1, 2, 2));
        if (v == null) {
            out.integer(-2);
        } else if (v.expiresAt() == Value.NO_EXPIRY) {
            out.integer(-1);
        } else {
            long remaining = Math.max(0, v.expiresAt() - System.currentTimeMillis());
            out.integer(seconds ? (remaining + 500) / 1000 : remaining);
        }
    }

    private void persist(List<byte[]> args, RespWriter out) throws IOException {
        checkArity(args, 2, 2);
        boolean[] changed = new boolean[1];
        engine.update(args.get(1), cur -> {
            if (cur == null || cur.expiresAt() == Value.NO_EXPIRY) {
                return null;
            }
            changed[0] = true;
            return Value.of(cur.data());
        });
        out.integer(changed[0] ? 1 : 0);
    }

    private void keys(List<byte[]> args, RespWriter out) throws IOException {
        byte[] pattern = arg(args, 1, 2, 2);
        List<byte[]> matched = new ArrayList<>();
        for (KeyValue kv : engine.scan(null, null, Integer.MAX_VALUE)) {
            if (Glob.matches(pattern, kv.key())) {
                matched.add(kv.key());
            }
        }
        out.arrayHeader(matched.size());
        matched.forEach(out::bulk);
    }

    /**
     * RANGE start end [LIMIT n] — ordered range scan over [start, end), a capability hash-based
     * stores like Redis lack. "-" and "+" mean unbounded. Replies with a flat key/value array.
     */
    private void range(List<byte[]> args, RespWriter out) throws IOException {
        if (args.size() != 3 && args.size() != 5) {
            throw wrongArity(args);
        }
        byte[] from = "-".equals(Bytes.str(args.get(1))) ? null : args.get(1);
        byte[] to = "+".equals(Bytes.str(args.get(2))) ? null : args.get(2);
        int limit = 1000;
        if (args.size() == 5) {
            if (!"LIMIT".equalsIgnoreCase(Bytes.str(args.get(3)))) {
                throw new CommandException("ERR syntax error");
            }
            long n = parseLong(args.get(4));
            if (n < 0) {
                throw new CommandException("ERR LIMIT must be non-negative");
            }
            limit = (int) Math.min(n, Integer.MAX_VALUE);
        }
        List<KeyValue> rows = engine.scan(from, to, limit);
        out.arrayHeader(rows.size() * 2);
        for (KeyValue kv : rows) {
            out.bulk(kv.key());
            out.bulk(kv.value().data());
        }
    }

    private void compact(RespWriter out) {
        Thread.ofVirtual().name("manual-compaction").start(() -> {
            try {
                engine.compact();
                LOG.log(INFO, "Manual compaction finished");
            } catch (IOException | RuntimeException e) {
                LOG.log(ERROR, "Manual compaction failed", e);
            }
        });
        out.simple("Background compaction started");
    }

    private String info() {
        var es = engine.stats();
        var cache = engine.blockCache();
        long lookups = cache.hits() + cache.misses();
        StringBuilder sb = new StringBuilder();
        sb.append("# Server\r\n")
                .append("stratadb_version:").append(VERSION).append("\r\n")
                .append("java_version:").append(Runtime.version()).append("\r\n")
                .append("uptime_in_seconds:").append((System.currentTimeMillis() - stats.startMillis) / 1000).append("\r\n")
                .append("\r\n# Clients\r\n")
                .append("connected_clients:").append(stats.connectedClients.get()).append("\r\n")
                .append("total_connections_received:").append(stats.totalConnections.sum()).append("\r\n")
                .append("total_commands_processed:").append(stats.totalCommands.sum()).append("\r\n")
                .append("\r\n# Storage\r\n")
                .append("memtable_bytes:").append(engine.memtableBytes()).append("\r\n")
                .append("sstable_count:").append(engine.tableCount()).append("\r\n")
                .append("sstable_bytes:").append(engine.diskBytes()).append("\r\n")
                .append("wal_sync_mode:").append(engine.options().walSyncMode().name().toLowerCase(Locale.ROOT)).append("\r\n")
                .append("writes:").append(es.writes()).append("\r\n")
                .append("reads:").append(es.reads()).append("\r\n")
                .append("flushes:").append(es.flushes()).append("\r\n")
                .append("compactions:").append(es.compactions()).append("\r\n")
                .append("bytes_flushed:").append(es.bytesFlushed()).append("\r\n")
                .append("bytes_compacted:").append(es.bytesCompacted()).append("\r\n")
                .append("write_stall_ms:").append(es.writeStallMillis()).append("\r\n")
                .append("wal_records_replayed:").append(es.walRecordsReplayed()).append("\r\n")
                .append("bloom_filter_skips:").append(es.bloomFilterSkips()).append("\r\n")
                .append("bloom_filter_false_positives:").append(es.bloomFilterFalsePositives()).append("\r\n")
                .append("block_cache_bytes:").append(cache.usedBytes()).append("\r\n")
                .append("block_cache_hit_rate:")
                .append(lookups == 0 ? "0.00" : String.format(Locale.ROOT, "%.2f", 100.0 * cache.hits() / lookups))
                .append("%\r\n");
        return sb.toString();
    }

    // ------------------------------------------------------------------ argument helpers

    private static byte[] arg(List<byte[]> args, int index, int minArity, int maxArity) {
        checkArity(args, minArity, maxArity);
        return args.get(index);
    }

    private static void checkArity(List<byte[]> args, int min, int max) {
        if (args.size() < min || args.size() > max) {
            throw wrongArity(args);
        }
    }

    private static CommandException wrongArity(List<byte[]> args) {
        return new CommandException("ERR wrong number of arguments for '"
                + Bytes.str(args.get(0)).toLowerCase(Locale.ROOT) + "' command");
    }

    private static long parseLong(byte[] b) {
        try {
            return Long.parseLong(new String(b, US_ASCII));
        } catch (NumberFormatException e) {
            throw new CommandException("ERR value is not an integer or out of range");
        }
    }
}
