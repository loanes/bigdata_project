# Do left-handed players have an edge in tennis? (ATP 2019-2025)

## Authors
- BEDEN Flavien
- SACREZ Loane

## Prerequisites
- An Onyxia `vscode-pyspark` service (S3 credentials configured automatically)
- `aws` CLI (pre-installed on Onyxia), `curl`

## Dataset
- Name: TML-Database (ATP matches), seasons 2019 to 2025, 7 CSV files
- URL: https://github.com/Tennismylife/TML-Database
- License: educational / non-commercial use (derived from JeffSackmann/tennis_atp, CC BY-NC-SA 4.0)
- Download date: 2026-12-08
- Size: 3,993,988 bytes (~4.0 MB), 18,940 matches

## Problem statement
Left-handed players account for only about 13% of ATP match wins, yet they are widely believed to have an advantage.
At equal ranking, does a left-hander win more often than a right-hander, and does this edge depend on the surface (hard, clay, grass)?

## S3 paths
- Bronze (raw): `s3://user-l-sacrez-ece/tennis/bronze/`
- Silver (cleaned): `s3://user-l-sacrez-ece/tennis/silver/`
- Gold (results): `s3://user-l-sacrez-ece/tennis/gold/`

## Reproduction
```bash
export BUCKET="$KUBERNETES_NAMESPACE"
bash src/00_download_raw_data.sh     # downloads the 7 raw CSV files into data/raw/
bash src/01_create_bronze_layer.sh    # uploads them to the S3 bronze layer
```
