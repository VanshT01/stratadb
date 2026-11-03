package io.stratadb.storage;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;

/**
 * A space-efficient probabilistic set used to skip SSTables that cannot contain a key.
 *
 * <p>Uses MurmurHash64A and the Kirsch–Mitzenmacher double-hashing trick to derive
 * {@code k} bit positions from a single 64-bit hash. With 10 bits per key the false-positive
 * rate is about 1%, so ~99% of point lookups for absent keys never touch disk.
 */
public final class BloomFilter {

    private static final VarHandle LONG_LE =
            MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.LITTLE_ENDIAN);

    private final long[] words;
    private final long numBits;
    private final int numHashes;

    private BloomFilter(long[] words, int numHashes) {
        this.words = words;
        this.numBits = (long) words.length * Long.SIZE;
        this.numHashes = numHashes;
    }

    public static BloomFilter create(int expectedKeys, int bitsPerKey) {
        long bits = Math.max(64L, (long) Math.max(1, expectedKeys) * bitsPerKey);
        int numWords = (int) Math.min(Integer.MAX_VALUE - 8, (bits + 63) / 64);
        // Optimal k = (m/n) * ln 2.
        int k = (int) Math.max(1, Math.min(30, Math.round(bitsPerKey * Math.log(2))));
        return new BloomFilter(new long[numWords], k);
    }

    public void add(byte[] key) {
        long hash = murmur64(key);
        long h1 = (int) hash;
        long h2 = (int) (hash >>> 32);
        for (int i = 0; i < numHashes; i++) {
            long bit = Math.floorMod(h1 + i * h2, numBits);
            words[(int) (bit >>> 6)] |= 1L << bit;
        }
    }

    /** Returns false only if {@code key} was definitely never added. */
    public boolean mightContain(byte[] key) {
        long hash = murmur64(key);
        long h1 = (int) hash;
        long h2 = (int) (hash >>> 32);
        for (int i = 0; i < numHashes; i++) {
            long bit = Math.floorMod(h1 + i * h2, numBits);
            if ((words[(int) (bit >>> 6)] & (1L << bit)) == 0) {
                return false;
            }
        }
        return true;
    }

    int serializedSize() {
        return 8 + words.length * Long.BYTES;
    }

    void writeTo(ByteBuffer out) {
        out.putInt(numHashes).putInt(words.length);
        for (long w : words) {
            out.putLong(w);
        }
    }

    static BloomFilter readFrom(ByteBuffer in) {
        int k = in.getInt();
        long[] words = new long[in.getInt()];
        for (int i = 0; i < words.length; i++) {
            words[i] = in.getLong();
        }
        return new BloomFilter(words, k);
    }

    /** MurmurHash64A by Austin Appleby. */
    static long murmur64(byte[] data) {
        final long m = 0xc6a4a7935bd1e995L;
        final int r = 47;
        long h = 0x9747b28cL ^ (data.length * m);
        int aligned = data.length & ~7;
        for (int i = 0; i < aligned; i += 8) {
            long k = (long) LONG_LE.get(data, i);
            k *= m;
            k ^= k >>> r;
            k *= m;
            h ^= k;
            h *= m;
        }
        int rem = data.length & 7;
        if (rem > 0) {
            long tail = 0;
            for (int i = rem - 1; i >= 0; i--) {
                tail = (tail << 8) | (data[aligned + i] & 0xffL);
            }
            h ^= tail;
            h *= m;
        }
        h ^= h >>> r;
        h *= m;
        h ^= h >>> r;
        return h;
    }
}
