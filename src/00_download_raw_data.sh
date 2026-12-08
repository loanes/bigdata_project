# Downloads the raw data (ATP seasons 2019-2025) from TML-Database.
set -euo pipefail

BASE_URL="https://raw.githubusercontent.com/Tennismylife/TML-Database/master"
OUT_DIR="data/raw"
mkdir -p "$OUT_DIR"

for YEAR in $(seq 2019 2025); do
  echo "Downloading $YEAR.csv"
  curl -sSfL "$BASE_URL/$YEAR.csv" -o "$OUT_DIR/atp_matches_$YEAR.csv"
done

echo "Total size (must be between 1 and 5 MB):"
du -cb "$OUT_DIR"/*.csv | tail -1
wc -l "$OUT_DIR"/*.csv