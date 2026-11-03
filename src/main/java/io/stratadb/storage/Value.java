package io.stratadb.storage;

/**
 * A versioned cell in the LSM tree.
 *
 * <p>A {@code null} {@link #data()} is a <em>tombstone</em>: it records a deletion and shadows
 * older values for the same key in lower layers until compaction can drop it.
 *
 * @param data      the payload, or {@code null} for a tombstone
 * @param expiresAt absolute expiry in epoch millis, or {@link #NO_EXPIRY}
 */
public record Value(byte[] data, long expiresAt) {

    public static final long NO_EXPIRY = 0L;

    public static Value of(byte[] data) {
        return new Value(data, NO_EXPIRY);
    }

    public static Value tombstone() {
        return new Value(null, NO_EXPIRY);
    }

    public boolean isTombstone() {
        return data == null;
    }

    public boolean isExpired(long nowMillis) {
        return expiresAt != NO_EXPIRY && expiresAt <= nowMillis;
    }

    /** True when a read at {@code nowMillis} must treat the key as absent. */
    public boolean isDead(long nowMillis) {
        return isTombstone() || isExpired(nowMillis);
    }

    /** Approximate in-memory footprint, used for memtable sizing. */
    int footprint() {
        return 16 + (data == null ? 0 : data.length);
    }
}
