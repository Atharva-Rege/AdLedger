# Spark shuffle-partition tuning

Run date 2026-12-13 (916,881 landing rows read, window ds-3..ds), local[*] on the dev laptop, median of 3 runs after a warm-up.

| spark.sql.shuffle.partitions | median runtime (s) | best (s) |
|---|---|---|
| 4 | 6.1 | 5.9 |
| 16 | 5.4 | 5.2 |
| 64 | 5.7 | 5.5 |
| 200 | 6.6 | 6.3 |

Fastest: 16 partitions. Note: the run includes reading gzip CSVs (not splittable), so only the dedupe/repartition stages change with this setting.
