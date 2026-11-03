package io.stratadb.storage;

import java.util.Arrays;
import java.util.Comparator;

import static java.nio.charset.StandardCharsets.UTF_8;

/** Helpers for working with binary keys. Keys are ordered lexicographically as unsigned bytes. */
public final class Bytes {

    public static final Comparator<byte[]> COMPARATOR = Arrays::compareUnsigned;

    private Bytes() {
    }

    public static byte[] utf8(String s) {
        return s.getBytes(UTF_8);
    }

    public static String str(byte[] b) {
        return b == null ? null : new String(b, UTF_8);
    }
}
