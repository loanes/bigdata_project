"""
Independent verification of the gold result with DuckDB.

The left-hander edge is recomputed from the SILVER Parquet files with a different
engine (DuckDB instead of Spark) and a different formulation (pure SQL on the match
rows, without the player_matches table of the gold job). The result is then compared
with the gold table written by Spark.

"""
import os
import sys
import time

import duckdb

BUCKET = os.environ.get("BUCKET", os.environ.get("KUBERNETES_NAMESPACE", ""))
SILVER = sys.argv[1] if len(sys.argv) > 1 else f"s3://{BUCKET}/tennis/silver/matches"
GOLD = sys.argv[2] if len(sys.argv) > 2 else f"s3://{BUCKET}/tennis/gold"

start = time.time()
con = duckdb.connect()
if "AWS_S3_ENDPOINT" in os.environ:
    con.sql("INSTALL httpfs; LOAD httpfs;")
    con.execute(f"""
        CREATE SECRET s3_onyxia (
            TYPE s3,
            KEY_ID '{os.environ["AWS_ACCESS_KEY_ID"]}',
            SECRET '{os.environ["AWS_SECRET_ACCESS_KEY"]}',
            SESSION_TOKEN '{os.environ.get("AWS_SESSION_TOKEN", "")}',
            ENDPOINT '{os.environ["AWS_S3_ENDPOINT"]}',
            REGION '{os.environ.get("AWS_DEFAULT_REGION", "us-east-1")}',
            URL_STYLE 'path'
        )
    """)

con.sql(f"""
    CREATE TABLE usable AS
    SELECT surface, winner_hand, loser_hand, winner_rank, loser_rank
    FROM read_parquet('{SILVER}/**/*.parquet', hive_partitioning = true)
    WHERE NOT is_retirement AND surface IS NOT NULL
      AND winner_hand IS NOT NULL AND loser_hand IS NOT NULL
      AND winner_rank IS NOT NULL AND loser_rank IS NOT NULL
""")

# Same ranking-gap buckets as the gold job: log2(opponent rank / player rank)
BUCKET_SQL = """CASE WHEN g < -2 THEN 1 WHEN g < -1 THEN 2 WHEN g < -0.5 THEN 3 WHEN g < 0 THEN 4
                     WHEN g < 0.5 THEN 5 WHEN g < 1 THEN 6 WHEN g < 2 THEN 7 ELSE 8 END"""

result = con.sql(f"""
    WITH rr AS (            -- right-hander vs right-hander: winner side (won=1) and loser side (won=0)
        SELECT log2(loser_rank / winner_rank) AS g, 1 AS won FROM usable WHERE winner_hand = 'R' AND loser_hand = 'R'
        UNION ALL
        SELECT log2(winner_rank / loser_rank), 0 FROM usable WHERE winner_hand = 'R' AND loser_hand = 'R'
    ),
    baseline AS (SELECT {BUCKET_SQL} AS b, avg(won) AS p FROM rr GROUP BY b),
    lr AS (                 -- left-hander vs right-hander, seen from the left-hander
        SELECT surface, log2(loser_rank / winner_rank) AS g, 1 AS won FROM usable WHERE winner_hand = 'L' AND loser_hand = 'R'
        UNION ALL
        SELECT surface, log2(winner_rank / loser_rank), 0 FROM usable WHERE winner_hand = 'R' AND loser_hand = 'L'
    ),
    lr_bucketed AS (SELECT surface, won, {BUCKET_SQL} AS b FROM lr)
    SELECT coalesce(surface, 'All') AS surface,
           count(*) AS lr_matches,
           sum(won)::INTEGER AS lefty_wins,
           round(100 * avg(won), 1) AS raw_lefty_win_rate_pct,
           round(100 * avg(p), 1) AS expected_win_rate_pct,
           round(100 * (avg(won) - avg(p)), 1) AS edge_pp
    FROM lr_bucketed JOIN baseline USING (b)
    GROUP BY ROLLUP (surface)
    ORDER BY surface = 'All' OR surface IS NULL, surface
""").df()

gold = con.sql(f"""
    SELECT surface, lr_matches, lefty_wins, raw_lefty_win_rate_pct, expected_win_rate_pct, edge_pp
    FROM read_parquet('{GOLD}/lefty_edge_by_surface/*.parquet')
""").df()

print("=== DuckDB recomputation from silver ===")
print(result.to_string(index=False))
print("\n=== Gold table written by Spark ===")
print(gold.to_string(index=False))

merged = result.merge(gold, on="surface", suffixes=("_duckdb", "_spark"))
for col in ["lr_matches", "lefty_wins", "raw_lefty_win_rate_pct", "expected_win_rate_pct", "edge_pp"]:
    assert (merged[f"{col}_duckdb"] == merged[f"{col}_spark"]).all(), f"Mismatch on {col}"
assert len(merged) == len(gold) == 4

print("\nVERIFICATION OK: DuckDB and Spark give identical results for the 4 rows.")
print(f"Duration: {time.time() - start:.1f} s")
print(f"Namespace: {os.environ.get('KUBERNETES_NAMESPACE', 'local')}")
print(time.strftime("%a %d %b %Y %H:%M:%S %Z"))