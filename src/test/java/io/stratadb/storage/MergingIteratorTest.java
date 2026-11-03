package io.stratadb.storage;

import org.junit.jupiter.api.Test;

import java.util.Iterator;
import java.util.List;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

class MergingIteratorTest {

    private static Iterator<KeyValue> source(String... kvs) {
        return IntStream.range(0, kvs.length / 2)
                .mapToObj(i -> new KeyValue(Bytes.utf8(kvs[2 * i]), Value.of(Bytes.utf8(kvs[2 * i + 1]))))
                .iterator();
    }

    @Test
    void newestSourceWinsAndOutputIsSorted() {
        MergingIterator it = new MergingIterator(List.of(
                source("b", "new-b", "d", "new-d"),
                source("a", "old-a", "b", "old-b", "c", "old-c"),
                source("b", "oldest-b", "e", "oldest-e")));
        StringBuilder sb = new StringBuilder();
        while (it.hasNext()) {
            KeyValue kv = it.next();
            sb.append(Bytes.str(kv.key())).append('=').append(Bytes.str(kv.value().data())).append(' ');
        }
        assertEquals("a=old-a b=new-b c=old-c d=new-d e=oldest-e ", sb.toString());
    }

    @Test
    void emptySources() {
        assertFalse(new MergingIterator(List.of(source(), source())).hasNext());
    }
}
