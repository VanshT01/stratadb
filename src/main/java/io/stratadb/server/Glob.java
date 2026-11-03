package io.stratadb.server;

/**
 * Redis-style glob matching for KEYS: {@code *}, {@code ?}, {@code [abc]}, {@code [^a-z]} and
 * backslash escapes. Uses iterative backtracking to the last {@code *}, which runs in
 * O(pattern × text) worst case instead of the exponential blow-up of naive recursion.
 */
final class Glob {

    private Glob() {
    }

    static boolean matches(byte[] pattern, byte[] text) {
        int p = 0;
        int t = 0;
        int starP = -1;
        int starT = 0;
        while (t < text.length) {
            if (p < pattern.length && pattern[p] == '*') {
                starP = p++;
                starT = t;
                continue;
            }
            int consumed = p < pattern.length ? matchToken(pattern, p, text[t]) : -1;
            if (consumed > 0) {
                p += consumed;
                t++;
            } else if (starP >= 0) {
                p = starP + 1;
                t = ++starT;
            } else {
                return false;
            }
        }
        while (p < pattern.length && pattern[p] == '*') {
            p++;
        }
        return p == pattern.length;
    }

    /** If the single-character token at {@code pattern[p]} matches {@code c}, returns its length; else -1. */
    private static int matchToken(byte[] pattern, int p, byte c) {
        int len = pattern.length;
        switch (pattern[p]) {
            case '?':
                return 1;
            case '\\':
                if (p + 1 < len) {
                    return pattern[p + 1] == c ? 2 : -1;
                }
                return c == '\\' ? 1 : -1;
            case '[': {
                int i = p + 1;
                boolean negate = i < len && pattern[i] == '^';
                if (negate) {
                    i++;
                }
                boolean matched = false;
                while (i < len && pattern[i] != ']') {
                    if (pattern[i] == '\\' && i + 1 < len) {
                        matched |= pattern[i + 1] == c;
                        i += 2;
                    } else if (i + 2 < len && pattern[i + 1] == '-' && pattern[i + 2] != ']') {
                        int lo = Math.min(pattern[i] & 0xff, pattern[i + 2] & 0xff);
                        int hi = Math.max(pattern[i] & 0xff, pattern[i + 2] & 0xff);
                        matched |= (c & 0xff) >= lo && (c & 0xff) <= hi;
                        i += 3;
                    } else {
                        matched |= pattern[i] == c;
                        i++;
                    }
                }
                if (i >= len) {
                    return c == '[' ? 1 : -1; // unterminated class: treat '[' literally
                }
                return matched != negate ? i - p + 1 : -1;
            }
            default:
                return pattern[p] == c ? 1 : -1;
        }
    }
}
