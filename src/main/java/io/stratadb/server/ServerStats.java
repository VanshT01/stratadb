package io.stratadb.server;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.LongAdder;

/** Server-level counters shared by all event loops. */
final class ServerStats {

    final long startMillis = System.currentTimeMillis();
    final AtomicInteger connectedClients = new AtomicInteger();
    final LongAdder totalConnections = new LongAdder();
    final LongAdder totalCommands = new LongAdder();
    final LongAdder rejectedConnections = new LongAdder();
}
