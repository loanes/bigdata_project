# Do left-handed players have an edge in tennis? (ATP 2019-2025)

## Authors
- BEDEN Flavien
- SACREZ Loane

## Prerequisites
- An Onyxia `vscode-pyspark` service (Spark 4.3, Python, `aws` CLI; S3 credentials come from the `AWS_*` environment variables)
- `pip install duckdb` (for the verification and benchmark steps)

## Dataset
- Name: TML-Database (ATP matches), seasons 2019 to 2025, 7 CSV files
- URL: https://github.com/Tennismylife/TML-Database
- License: educational / non-commercial use (derived from JeffSackmann/tennis_atp, CC BY-NC-SA 4.0)
- Download date: 2026-12-08
- Size: 3,993,988 bytes (~4.0 MB), 18,940 matches

## Problem statement
Left-handed players account for only about 13% of ATP match wins, yet they are widely believed to have an advantage.
At equal ranking, does a left-hander win more often than a right-hander, and does this edge depend on the surface (hard, clay, grass)?
**Answer: no measurable edge (-0.1 points, 95% margin +/- 1.4), on any surface.**

## S3 paths
- Bronze (raw CSV): `s3://user-l-sacrez-ece/tennis/bronze/`
- Silver (cleaned Parquet, partitioned by season): `s3://user-l-sacrez-ece/tennis/silver/matches/`
- Gold (results): `s3://user-l-sacrez-ece/tennis/gold/` (`lefty_edge_by_surface/`, `lefty_edge_by_surface_csv/`, `rank_gap_baseline/`, `player_matches/`)

## Reproduction
Run in a terminal of an Onyxia `vscode-pyspark` service. Every script reads and writes `s3://$BUCKET/tennis/...`; `BUCKET` defaults to your namespace, so another user can reproduce everything in their own bucket.
```bash
git clone https://github.com/loanes/bigdata_project.git && cd bigdata_project
export BUCKET="$KUBERNETES_NAMESPACE"
pip install duckdb
```

| Step | Command | Expected output | Time* |
|---|---|---|---|
| 1. Download raw data | `bash src/00_download_raw_data.sh` | `3993988 total` (7 files in `data/raw/`) | seconds |
| 2. Bronze | `bash src/01_create_bronze_layer.sh` | `Total Objects: 7`, `Total Size: 3.8 MiB` | seconds |
| 3. Silver | `spark-submit src/02_create_silver_layer.py 2>/dev/null` | `[QUALITY]` counts, `Silver rows written 18809` | ~66 s |
| 4. Gold | `spark-submit src/03_create_gold_layer.py 2>/dev/null` | GOLD table, row `All`: `4133`, `1989`, edge `-0.1` | ~66 s |
| 5. Verification | `python src/04_verify_with_duckdb.py` | `VERIFICATION OK` (DuckDB = Spark on 4 rows) | ~2 s |
| 6. Benchmark | `python src/05_benchmark.py 2>/dev/null` | sizes and median times (CSV vs Parquet, Spark vs DuckDB) | ~1-2 min |

*Measured on Onyxia, Spark in local mode.

Check the outputs in S3 at any time:
```bash
aws s3 ls "s3://$BUCKET/tennis/" --recursive --human-readable --summarize
```

**Restart.** Each step overwrites its own output (`aws s3 cp`, Spark `mode("overwrite")`) and only reads the previous layer, so a failed step is simply re-run alone, without redoing the earlier ones. Steps 3 to 6 stop with an `AssertionError` if a consistency check fails (row counts, gold vs DuckDB), so a wrong result is never written silently.

Screenshots of each run (namespace, date and time visible) are in `evidence/` (01 to 08).
