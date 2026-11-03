package io.stratadb.storage;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static java.nio.charset.StandardCharsets.UTF_8;
import static java.nio.file.StandardCopyOption.ATOMIC_MOVE;
import static java.nio.file.StandardCopyOption.REPLACE_EXISTING;
import static java.nio.file.StandardOpenOption.WRITE;

/**
 * The durable list of live SSTables. It is the single source of truth for which files make up
 * the tree: it is rewritten via write-to-temp + fsync + atomic rename, so a crash mid-flush or
 * mid-compaction leaves either the old or the new table set, never a mix. Files on disk that the
 * manifest does not list are orphans from an interrupted operation and are deleted on startup.
 */
final class Manifest {

    static final String FILE_NAME = "MANIFEST";

    /** @param tableIds live SSTable ids, newest first */
    record State(long nextFileId, List<Long> tableIds) {
    }

    private Manifest() {
    }

    static State load(Path dir) throws IOException {
        Path file = dir.resolve(FILE_NAME);
        if (!Files.exists(file)) {
            return new State(1, List.of());
        }
        long nextFileId = 1;
        List<Long> tables = new ArrayList<>();
        for (String line : Files.readAllLines(file, UTF_8)) {
            String[] parts = line.trim().split("\\s+");
            switch (parts[0]) {
                case "next-file-id" -> nextFileId = Long.parseLong(parts[1]);
                case "table" -> tables.add(Long.parseLong(parts[1]));
                case "" -> { }
                default -> throw new CorruptionException("unrecognized manifest line: " + line);
            }
        }
        return new State(nextFileId, List.copyOf(tables));
    }

    static void save(Path dir, State state) throws IOException {
        StringBuilder sb = new StringBuilder();
        sb.append("next-file-id ").append(state.nextFileId()).append('\n');
        for (long id : state.tableIds()) {
            sb.append("table ").append(id).append('\n');
        }
        Path tmp = dir.resolve(FILE_NAME + ".tmp");
        Files.writeString(tmp, sb, UTF_8);
        try (FileChannel ch = FileChannel.open(tmp, WRITE)) {
            ch.force(true);
        }
        Files.move(tmp, dir.resolve(FILE_NAME), ATOMIC_MOVE, REPLACE_EXISTING);
        IoUtil.fsyncDirectory(dir);
    }
}
