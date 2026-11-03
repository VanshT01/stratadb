package io.stratadb.storage;

/** A key paired with its (possibly tombstoned) value, as produced by iterators over the tree. */
public record KeyValue(byte[] key, Value value) {
}
