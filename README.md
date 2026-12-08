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
Run from the repository root, in a terminal of the Onyxia `vscode-pyspark` service. The bucket is your namespace.
```bash
export BUCKET="$KUBERNETES_NAMESPACE"
pip install duckdb
bash src/00_download_raw_data.sh                 # 1. download the 7 raw CSV files into data/raw/ (prints 3993988 total)
bash src/01_create_bronze_layer.sh               # 2. upload them unchanged to s3://$BUCKET/tennis/bronze/
spark-submit src/02_create_silver_layer.py 2>/dev/null   # 3. clean -> Parquet in tennis/silver/ (prints the data quality counts, 18809 rows)
spark-submit src/03_create_gold_layer.py 2>/dev/null     # 4. compute the left-hander edge -> tennis/gold/
python src/04_verify_with_duckdb.py              # 5. recompute the result with DuckDB and compare (prints VERIFICATION OK)
python src/05_benchmark.py 2>/dev/null           # 6. measurements: CSV vs Parquet, Spark vs DuckDB
```
Restart: every step overwrites its output (`mode("overwrite")`, `aws s3 cp`), so any step can be re-run alone, in this order, from the previous layer.
If a command fails with `ExpiredToken` or `AccessDenied`, restart the Onyxia service to renew the temporary S3 credentials.
Screenshots of each run are in `evidence/` (01 to 08).
