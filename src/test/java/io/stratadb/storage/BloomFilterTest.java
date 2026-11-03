package io.stratadb.storage;

import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;

import static io.stratadb.storage.Bytes.utf8;
import static org.junit.jupiter.api.Assertions.assertTrue;

class BloomFilterTest {

    @Test
    void neverReportsFalseNegatives() {
        BloomFilter bloom = BloomFilter.create(10_000, 10);
        for (int i = 0; i < 10_000; i++) {
            bloom.add(utf8("key-" + i));
        }
        for (int i = 0; i < 10_000; i++) {
            assertTrue(bloom.mightContain(utf8("key-" + i)));
        }
    }

    @Test
    void falsePositiveRateMatchesTheory() {
        BloomFilter bloom = BloomFilter.create(50_000, 10);
        for (int i = 0; i < 50_000; i++) {
            bloom.add(utf8("present-" + i));
        }
        int falsePositives = 0;
        int probes = 100_000;
        for (int i = 0; i < probes; i++) {
            if (bloom.mightContain(utf8("absent-" + i))) {
                falsePositives++;
            }
        }
        double rate = (double) falsePositives / probes;
        assertTrue(rate < 0.02, "false positive rate too high: " + rate); // theory: ~0.8%
    }

    @Test
    void survivesSerialization() {
        BloomFilter bloom = BloomFilter.create(100, 10);
        bloom.add(utf8("hello"));
        ByteBuffer buf = ByteBuffer.allocate(bloom.serializedSize());
        bloom.writeTo(buf);
        buf.flip();
        assertTrue(BloomFilter.readFrom(buf).mightContain(utf8("hello")));
    }
}
