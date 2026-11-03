package io.stratadb.storage;

import java.io.IOException;

/** Thrown when on-disk data fails a checksum or structural validation. */
public final class CorruptionException extends IOException {

    public CorruptionException(String message) {
        super(message);
    }
}
