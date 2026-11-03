package io.stratadb.server;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import static io.stratadb.storage.Bytes.utf8;
import static org.junit.jupiter.api.Assertions.assertEquals;

class GlobTest {

    @ParameterizedTest
    @CsvSource({
            "*,            anything,      true",
            "user:*,       user:42,       true",
            "user:*,       order:42,      false",
            "h?llo,        hello,         true",
            "h?llo,        hllo,          false",
            "h[ae]llo,     hallo,         true",
            "h[ae]llo,     hillo,         false",
            "h[^e]llo,     hallo,         true",
            "h[^e]llo,     hello,         false",
            "h[a-c]llo,    hbllo,         true",
            "*a*b*c*,      xxaxxbxxcxx,   true",
            "*a*b*c*,      xxaxxcxxbxx,   false",
            "a\\*b,        a*b,           true",
            "a\\*b,        axb,           false",
            "'',           '',            true",
    })
    void matchesLikeRedis(String pattern, String text, boolean expected) {
        assertEquals(expected, Glob.matches(utf8(pattern), utf8(text)));
    }
}
