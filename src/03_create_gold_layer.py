"""
Creates the gold layer. The purpose is to answers the research question from the silver matches.

Question: at equal ranking, does a left-hander win more often than a right-hander,
and does this edge depend on the surface?

Method:
  1. Each match is seen from both players (one row per player per match).
  2. The ranking gap between a player and the opponent is grouped into buckets.
  3. Right-hander vs right-hander matches give the "normal" win rate for each
     ranking-gap bucket (no handedness effect possible).
  4. For left-hander vs right-hander matches, the expected wins of the left-hander
     are the sum of these normal win rates. Edge = actual win rate - expected win rate.
"""
import os
import sys
import time

from pyspark.sql import SparkSession

BUCKET = os.environ.get("BUCKET", os.environ.get("KUBERNETES_NAMESPACE", ""))
SILVER_PATH = sys.argv[1] if len(sys.argv) > 1 else f"s3a://{BUCKET}/tennis/silver/matches/"
GOLD_PATH = sys.argv[2] if len(sys.argv) > 2 else f"s3a://{BUCKET}/tennis/gold"


def build_spark():
    builder = SparkSession.builder.appName("tennis-gold").master("local[*]")
    if "AWS_S3_ENDPOINT" in os.environ:
        builder = (
            builder
            .config("spark.hadoop.fs.s3a.endpoint", f"https://{os.environ['AWS_S3_ENDPOINT']}")
            .config("spark.hadoop.fs.s3a.access.key", os.environ["AWS_ACCESS_KEY_ID"])
            .config("spark.hadoop.fs.s3a.secret.key", os.environ["AWS_SECRET_ACCESS_KEY"])
            .config("spark.hadoop.fs.s3a.session.token", os.environ.get("AWS_SESSION_TOKEN", ""))
            .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                    "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider")
            .config("spark.hadoop.fs.s3a.path.style.access", "true")
            .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        )
    return builder.getOrCreate()


def main():
    start = time.time()
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")
    spark.read.parquet(SILVER_PATH).createOrReplaceTempView("matches")

    # Matches usable for the question (completed, surface, both hands and both rankings known)
    spark.sql("""
        SELECT * FROM matches
        WHERE NOT is_retirement
          AND surface IS NOT NULL
          AND winner_hand IS NOT NULL AND loser_hand IS NOT NULL
          AND winner_rank IS NOT NULL AND loser_rank IS NOT NULL
    """).createOrReplaceTempView("usable")

    # One row per player per match (the winner's row and the loser's row)
    spark.sql("""
        SELECT season, surface, tourney_id, round,
               winner_hand AS hand, loser_hand AS opp_hand,
               winner_rank AS player_rank, loser_rank AS opp_rank, 1 AS won
        FROM usable
        UNION ALL
        SELECT season, surface, tourney_id, round,
               loser_hand, winner_hand, loser_rank, winner_rank, 0
        FROM usable
    """).createOrReplaceTempView("player_matches_raw")

    # Ranking gap bucket: log2(opponent rank / player rank). +1 = the opponent's rank number
    # is twice the player's (the player is clearly better ranked).
    spark.sql("""
        SELECT *,
               CASE
                 WHEN log2(opp_rank / player_rank) < -2   THEN '1: much worse ranked'
                 WHEN log2(opp_rank / player_rank) < -1   THEN '2: worse ranked'
                 WHEN log2(opp_rank / player_rank) < -0.5 THEN '3: slightly worse'
                 WHEN log2(opp_rank / player_rank) <  0   THEN '4: about equal (-)'
                 WHEN log2(opp_rank / player_rank) <  0.5 THEN '5: about equal (+)'
                 WHEN log2(opp_rank / player_rank) <  1   THEN '6: slightly better'
                 WHEN log2(opp_rank / player_rank) <  2   THEN '7: better ranked'
                 ELSE '8: much better ranked'
               END AS rank_gap_bucket
        FROM player_matches_raw
    """).createOrReplaceTempView("player_matches")

    # Win rate per ranking-gap bucket in right-hander vs right-hander matches
    baseline = spark.sql("""
        SELECT rank_gap_bucket, count(*) AS rr_player_matches, avg(won) AS baseline_win_rate
        FROM player_matches
        WHERE hand = 'R' AND opp_hand = 'R'
        GROUP BY rank_gap_bucket
    """)
    baseline.createOrReplaceTempView("baseline")

    # Left-hander vs right-hander matches, from the left-hander's side, with the expected win rate
    spark.sql("""
        SELECT p.*, b.baseline_win_rate AS expected_win
        FROM player_matches p
        JOIN baseline b USING (rank_gap_bucket)
        WHERE p.hand = 'L' AND p.opp_hand = 'R'
    """).createOrReplaceTempView("lefty_vs_righty")

    # Final answer, per surface and for all surfaces together.
    # ci95_pp = 95% margin of the edge (binomial variance of the expected wins).
    edge = spark.sql("""
        SELECT coalesce(surface, 'All') AS surface,
               count(*)                                   AS lr_matches,
               sum(won)                                   AS lefty_wins,
               round(100 * avg(won), 1)                   AS raw_lefty_win_rate_pct,
               round(100 * avg(expected_win), 1)          AS expected_win_rate_pct,
               round(100 * (avg(won) - avg(expected_win)), 1) AS edge_pp,
               round(100 * 1.96 * sqrt(sum(expected_win * (1 - expected_win))) / count(*), 1) AS ci95_pp
        FROM lefty_vs_righty
        GROUP BY ROLLUP(surface)
        ORDER BY CASE WHEN coalesce(surface, 'All') = 'All' THEN 1 ELSE 0 END, surface
    """)

    # Average ranking of left and right-handers in these matches
    ranks = spark.sql("""
        SELECT hand, count(*) AS player_matches,
               percentile_approx(player_rank, 0.5) AS median_rank
        FROM player_matches GROUP BY hand ORDER BY hand
    """)

    print("=== Baseline (right-hander vs right-hander) ===")
    baseline.orderBy("rank_gap_bucket").show(truncate=False)
    print("=== Ranking of left- and right-handers ===")
    ranks.show()
    print("=== GOLD: left-hander edge vs right-handers, at equal ranking ===")
    edge.show(truncate=False)

    # Every L vs R match appears exactly once from the left-hander's side
    n_lr = spark.sql("""SELECT count(*) AS n FROM usable
                        WHERE (winner_hand = 'L' AND loser_hand = 'R')
                           OR (winner_hand = 'R' AND loser_hand = 'L')""").first().n
    assert n_lr == edge.filter("surface = 'All'").first().lr_matches

    edge.coalesce(1).write.mode("overwrite").parquet(f"{GOLD_PATH}/lefty_edge_by_surface/")
    edge.coalesce(1).write.mode("overwrite").option("header", True).csv(f"{GOLD_PATH}/lefty_edge_by_surface_csv/")
    baseline.coalesce(1).write.mode("overwrite").parquet(f"{GOLD_PATH}/rank_gap_baseline/")
    spark.table("player_matches").write.mode("overwrite").parquet(f"{GOLD_PATH}/player_matches/")

    print(f"Gold layer written to {GOLD_PATH}")
    print(f"Duration: {time.time() - start:.1f} s")
    print(f"Namespace: {os.environ.get('KUBERNETES_NAMESPACE', 'local')}")
    print(time.strftime("%a %d %b %Y %H:%M:%S %Z"))
    spark.stop()


if __name__ == "__main__":
    main()
