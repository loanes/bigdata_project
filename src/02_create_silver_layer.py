"""
Creates the silver layer. It cleans the raw ATP match files of the bronze layer
and writes them as Parquet, partitioned by season.

"""
import os
import sys
import time

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

BUCKET = os.environ.get("BUCKET", os.environ.get("KUBERNETES_NAMESPACE", ""))
INPUT_PATH = sys.argv[1] if len(sys.argv) > 1 else f"s3a://{BUCKET}/tennis/bronze/"
OUTPUT_PATH = sys.argv[2] if len(sys.argv) > 2 else f"s3a://{BUCKET}/tennis/silver/matches/"
EXPECTED_COLUMNS = 50

INT_COLUMNS = [
    "draw_size", "match_num", "winner_seed", "winner_ht", "winner_rank", "winner_rank_points",
    "loser_seed", "loser_ht", "loser_rank", "loser_rank_points", "best_of", "minutes",
    "w_ace", "w_df", "w_svpt", "w_1stIn", "w_1stWon", "w_2ndWon", "w_SvGms", "w_bpSaved", "w_bpFaced",
    "l_ace", "l_df", "l_svpt", "l_1stIn", "l_1stWon", "l_2ndWon", "l_SvGms", "l_bpSaved", "l_bpFaced",
]
DOUBLE_COLUMNS = ["winner_age", "loser_age"]


def build_spark():
    builder = SparkSession.builder.appName("tennis-silver").master("local[*]")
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


def report(label, value):
    print(f"[QUALITY] {label:<55} {value:>7}")


def main():
    start = time.time()
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")

    # 1. Structural check: count the lines that do not have the expected number of fields
    lines = spark.read.text(INPUT_PATH).filter(~F.col("value").startswith("tourney_id,"))
    n_fields = F.size(F.split(F.col("value"), ","))
    truncated = lines.filter(n_fields != EXPECTED_COLUMNS)

    # 2. Read the CSV files (all columns as strings first, types are fixed below)
    raw = (
        spark.read.option("header", True).option("mode", "PERMISSIVE")
        .csv(INPUT_PATH)
        .withColumn("source_file", F.element_at(F.split(F.input_file_name(), "/"), -1))
    )
    n_raw = raw.count()

    # 3. Types
    df = raw
    for c in INT_COLUMNS:
        df = df.withColumn(c, F.col(c).cast("int"))
    for c in DOUBLE_COLUMNS:
        df = df.withColumn(c, F.col(c).cast("double"))
    df = (
        df.withColumn("match_date", F.to_date("tourney_date", "yyyyMMdd"))
        # season = year of the source file (some tournaments start in late December of the previous year)
        .withColumn("season", F.regexp_extract("source_file", r"(\d{4})", 1).cast("int"))
        .withColumn("surface", F.initcap(F.trim("surface")))
        .withColumn("winner_hand", F.when(F.col("winner_hand").isin("L", "R"), F.col("winner_hand")))
        .withColumn("loser_hand", F.when(F.col("loser_hand").isin("L", "R"), F.col("loser_hand")))
    )

    # 4. Flags describing the match outcome
    df = (
        df.withColumn("is_walkover", F.upper(F.col("score")).rlike("W/O|WALKOVER"))
        .withColumn("is_retirement", F.upper(F.col("score")).rlike("RET|DEF"))
        .withColumn("is_truncated_row", F.col("l_bpFaced").isNull() & F.col("w_ace").isNotNull())
    )

    # 5. Duplicates: same tournament, same players, same round -> keep one row
    w = Window.partitionBy("tourney_id", "winner_id", "loser_id", "round").orderBy("match_num")
    df = df.withColumn("rn", F.row_number().over(w))
    n_duplicates = df.filter(F.col("rn") > 1).count()
    df = df.filter(F.col("rn") == 1).drop("rn")

    # 6. Walkovers: no ball was played, the row says nothing about the players' level -> removed
    n_walkovers = df.filter("is_walkover").count()
    silver = df.filter(~F.col("is_walkover"))

    # Quality report (numbers used in section 4 of the report)
    report("Raw rows read (7 files)", n_raw)
    report("Truncated lines (wrong number of fields)", truncated.count())
    for row in truncated.select(F.substring("value", 1, 90).alias("v")).collect():
        print(f"[QUALITY]   example: {row.v}...")
    report("Duplicate matches removed", n_duplicates)
    report("Walkovers removed (W/O)", n_walkovers)
    report("Retirements kept but flagged (RET/DEF)", silver.filter("is_retirement").count())
    report("Rows with unknown winner or loser hand", silver.filter(
        F.col("winner_hand").isNull() | F.col("loser_hand").isNull()).count())
    report("Rows with missing surface", silver.filter(F.col("surface").isNull()).count())
    report("Rows with missing winner or loser ranking", silver.filter(
        F.col("winner_rank").isNull() | F.col("loser_rank").isNull()).count())
    n_silver = silver.count()
    report("Silver rows written", n_silver)

    assert n_silver == n_raw - n_duplicates - n_walkovers

    silver.write.mode("overwrite").partitionBy("season").parquet(OUTPUT_PATH)
    print(f"Silver layer written to {OUTPUT_PATH}")
    print(f"Duration: {time.time() - start:.1f} s")
    print(f"Namespace: {os.environ.get('KUBERNETES_NAMESPACE', 'local')}")
    print(time.strftime("%a %d %b %Y %H:%M:%S %Z"))
    spark.stop()


if __name__ == "__main__":
    main()
