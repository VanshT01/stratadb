package io.stratadb.server;

/** A malformed client request; the connection is closed after replying with the error. */
public final class RespException extends Exception {

    public RespException(String message) {
        super(message);
    }
}
