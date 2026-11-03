package io.stratadb.server;

import org.junit.jupiter.api.Test;

import java.util.List;

import static io.stratadb.storage.Bytes.str;
import static io.stratadb.storage.Bytes.utf8;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

class RespReaderTest {

    private static List<String> strings(List<byte[]> args) {
        return args.stream().map(b -> str(b)).toList();
    }

    @Test
    void parsesMultiBulkCommand() throws RespException {
        RespReader r = new RespReader();
        r.append(utf8("*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$5\r\nvalue\r\n"));
        assertEquals(List.of("SET", "key", "value"), strings(r.next()));
        assertNull(r.next());
    }

    @Test
    void handlesFramesSplitAcrossReadsByteByByte() throws RespException {
        byte[] frame = utf8("*2\r\n$3\r\nGET\r\n$10\r\nhello\r\nxyz\r\n");
        RespReader r = new RespReader();
        for (int i = 0; i < frame.length - 1; i++) {
            r.append(new byte[]{frame[i]});
            assertNull(r.next(), "should be incomplete after " + (i + 1) + " bytes");
        }
        r.append(new byte[]{frame[frame.length - 1]});
        assertEquals(List.of("GET", "hello\r\nxyz"), strings(r.next())); // binary-safe payload
    }

    @Test
    void parsesPipelinedCommandsFromOneRead() throws RespException {
        RespReader r = new RespReader();
        r.append(utf8("*1\r\n$4\r\nPING\r\n*2\r\n$4\r\nECHO\r\n$2\r\nhi\r\nPING inline\r\n"));
        assertEquals(List.of("PING"), strings(r.next()));
        assertEquals(List.of("ECHO", "hi"), strings(r.next()));
        assertEquals(List.of("PING", "inline"), strings(r.next()));
        assertNull(r.next());
    }

    @Test
    void handlesLargeValuesThatGrowTheBuffer() throws RespException {
        String big = "x".repeat(200_000);
        RespReader r = new RespReader();
        r.append(utf8("*2\r\n$4\r\nECHO\r\n$" + big.length() + "\r\n" + big + "\r\n"));
        assertEquals(big, strings(r.next()).get(1));
    }

    @Test
    void rejectsMalformedInput() {
        RespReader r = new RespReader();
        r.append(utf8("*1\r\n+oops\r\n"));
        assertThrows(RespException.class, r::next);
    }
}
