package io.stratadb.storage;

import java.util.List;

/**
 * Size-tiered compaction: merge runs of adjacent (by age) tables that have similar sizes.
 *
 * <p>Merging similar sizes keeps write amplification logarithmic — each byte is rewritten roughly
 * once per tier — while bounding the number of tables a read must consult. Only age-adjacent
 * tables are merged so the output can take their place without breaking newest-wins ordering.
 */
final class TieredCompactionPolicy {

    /** Half-open range [from, to) into the newest-first table list. */
    record Selection(int from, int to) {
    }

    private final int minWidth;
    private final double sizeRatio;
    private final int maxTables;

    TieredCompactionPolicy(int minWidth, double sizeRatio, int maxTables) {
        this.minWidth = minWidth;
        this.sizeRatio = sizeRatio;
        this.maxTables = maxTables;
    }

    /** Picks the widest run of similarly-sized adjacent tables, or null if none qualifies. */
    Selection pick(List<SSTableReader> newestFirst) {
        int n = newestFirst.size();
        if (n >= maxTables) {
            return new Selection(0, n);
        }
        Selection best = null;
        for (int i = 0; i < n; i++) {
            long min = newestFirst.get(i).fileSize();
            long max = min;
            int j = i + 1;
            while (j < n) {
                long size = newestFirst.get(j).fileSize();
                long newMin = Math.min(min, size);
                long newMax = Math.max(max, size);
                if (newMax > newMin * sizeRatio) {
                    break;
                }
                min = newMin;
                max = newMax;
                j++;
            }
            int width = j - i;
            if (width >= minWidth && (best == null || width > best.to() - best.from())) {
                best = new Selection(i, j);
            }
        }
        return best;
    }
}
