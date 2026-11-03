package io.stratadb.server;

import java.util.ArrayList;
import java.util.List;

import static java.nio.charset.StandardCharsets.UTF_8;

/** Tokenizes command lines and renders RESP replies the way redis-cli does, for the web console. */
final class CliFormatter {

    private CliFormatter() {
    }

    /**
     * Splits a command line into arguments, honouring "double quotes" (with \" \\ \n \t escapes)
     * and 'single quotes'. Returns null if a quote is unbalanced.
     */
    static List<byte[]> tokenize(String line) {
        List<byte[]> args = new ArrayList<>();
        int i = 0;
        int n = line.length();
        while (true) {
            while (i < n && Character.isWhitespace(line.charAt(i))) {
                i++;
            }
            if (i >= n) {
                return args;
            }
            StringBuilder arg = new StringBuilder();
            char quote = 0;
            while (i < n) {
                char c = line.charAt(i);
                if (quote == 0) {
                    if (Character.isWhitespace(c)) {
                        break;
                    }
                    if (c == '"' || c == '\'') {
                        quote = c;
                    } else {
                        arg.append(c);
                    }
                } else if (c == quote) {
                    quote = 0;
                } else if (quote == '"' && c == '\\' && i + 1 < n) {
                    char e = line.charAt(++i);
                    arg.append(switch (e) {
                        case 'n' -> '\n';
                        case 't' -> '\t';
                        case 'r' -> '\r';
                        default -> e;
                    });
                } else {
                    arg.append(c);
                }
                i++;
            }
            if (quote != 0) {
                return null;
            }
            args.add(arg.toString().getBytes(UTF_8));
        }
    }

    /** Renders a single RESP reply as redis-cli would print it. */
    static String format(byte[] resp) {
        StringBuilder out = new StringBuilder();
        new Reader(resp).value(out, 0);
        return out.toString();
    }

    private static final class Reader {
        private final byte[] buf;
        private int pos;

        Reader(byte[] buf) {
            this.buf = buf;
        }

        void value(StringBuilder out, int indent) {
            char type = (char) buf[pos++];
            String line = line();
            switch (type) {
                case '+' -> out.append(line);
                case '-' -> out.append("(error) ").append(line);
                case ':' -> out.append("(integer) ").append(line);
                case '$' -> {
                    int len = Integer.parseInt(line);
                    if (len < 0) {
                        out.append("(nil)");
                        return;
                    }
                    String s = new String(buf, pos, len, UTF_8);
                    pos += len + 2;
                    if (s.indexOf('\n') >= 0) {
                        out.append(s.replace("\r\n", "\n").stripTrailing()); // multi-line text such as INFO
                    } else {
                        out.append('"').append(s.replace("\\", "\\\\").replace("\"", "\\\"")).append('"');
                    }
                }
                case '*' -> {
                    int count = Integer.parseInt(line);
                    if (count <= 0) {
                        out.append(count == 0 ? "(empty array)" : "(nil)");
                        return;
                    }
                    int width = Integer.toString(count).length();
                    for (int i = 0; i < count; i++) {
                        if (i > 0) {
                            out.append('\n').append(" ".repeat(indent));
                        }
                        String label = String.format("%" + width + "d) ", i + 1);
                        out.append(label);
                        value(out, indent + label.length());
                    }
                }
                default -> out.append(line);
            }
        }

        private String line() {
            int start = pos;
            while (buf[pos] != '\r') {
                pos++;
            }
            String s = new String(buf, start, pos - start, UTF_8);
            pos += 2;
            return s;
        }
    }
}
