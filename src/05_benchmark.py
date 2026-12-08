"""
Measurements used to justify the technical choices (section 3 of the report):
  1. Storage: raw CSV (bronze) vs Parquet (silver)
  2. Query time: the same aggregation on CSV vs Parquet (DuckDB)
  3. Engine: the same aggregation on the silver Parquet with Spark vs DuckDB

Each query is run 5 times; the median time is reported.

"""
import os
import statistics
import subprocess
import sys
import time

import duckdb
from pyspark.sql import SparkSession

BUCKET = os.environ.get("BUCKET", os.environ.get("KUBERNETES_NAMESPACE", ""))
ON_S3 = len(sys.argv) == 1
BRONZE = sys.argv[1] if not ON_S3 else f"s3://{BUCKET}/tennis/bronze"
SILVER = sys.argv[2] if not ON_S3 else f"s3://{BUCKET}/tennis/silver/matches"
RUNS = 5

QUERY = """
    SELECT surface, winner_hand, count(*) AS wins
    FROM {table}
    WHERE surface IS NOT NULL AND winner_hand IN ('L', 'R')
    GROUP BY surface, winner_hand
    ORDER BY surface, winner_hand
"""


def median_time(fn):
    times = []
    for _ in range(RUNS):
        t0 = time.perf_counter()
        fn()
        times.append(time.perf_counter() - t0)
    return statistics.median(times)


def folder_size(path):
    if ON_S3:
        out = subprocess.run(["aws", "s3", "ls", path + "/", "--recursive", "--summarize"],
                             capture_output=True, text=True, check=True).stdout
        line = [l for l in out.splitlines() if "Total Size" in l][0]
        return int(line.split(":")[1])
    return sum(os.path.getsize(os.path.join(d, f)) for d, _, fs in os.walk(path) for f in fs
               if f.endswith((".csv", ".parquet")))


def build_spark():
    builder = SparkSession.builder.appName("tennis-benchmark").master("local[*]")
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

    # 1. Storage
    csv_bytes = folder_size(BRONZE)
    parquet_bytes = folder_size(SILVER)

    # 2. CSV vs Parquet with DuckDB
    csv_table = f"read_csv('{BRONZE}/*.csv', union_by_name = true, null_padding = true)"
    parquet_table = f"read_parquet('{SILVER}/**/*.parquet', hive_partitioning = true)"
    t_duck_csv = median_time(lambda: con.sql(QUERY.format(table=csv_table)).fetchall())
    t_duck_parquet = median_time(lambda: con.sql(QUERY.format(table=parquet_table)).fetchall())

    # 3. Spark vs DuckDB on the same Parquet files
    t0 = time.perf_counter()
    spark = build_spark()
    spark.sparkContext.setLogLevel("ERROR")
    spark_silver = SILVER.replace("s3://", "s3a://") + "/"
    spark.read.parquet(spark_silver).createOrReplaceTempView("silver")
    t_spark_start = time.perf_counter() - t0
    t_spark_parquet = median_time(lambda: spark.sql(QUERY.format(table="silver")).collect())

    # Same answer from both engines
    assert sorted(map(tuple, spark.sql(QUERY.format(table="silver")).collect())) == \
        sorted(con.sql(QUERY.format(table=parquet_table)).fetchall())

    print("=== BENCHMARK (median of 5 runs) ===")
    print(f"{'Measure':<48}{'Value':>12}")
    print(f"{'Bronze size, 7 CSV files (bytes)':<48}{csv_bytes:>12,}")
    print(f"{'Silver size, Parquet files (bytes)':<48}{parquet_bytes:>12,}")
    print(f"{'Parquet / CSV size ratio':<48}{parquet_bytes / csv_bytes:>12.2f}")
    print(f"{'DuckDB query on CSV (s)':<48}{t_duck_csv:>12.3f}")
    print(f"{'DuckDB query on Parquet (s)':<48}{t_duck_parquet:>12.3f}")
    print(f"{'Spark session start + read (s)':<48}{t_spark_start:>12.3f}")
    print(f"{'Spark query on Parquet (s)':<48}{t_spark_parquet:>12.3f}")
    print(f"Namespace: {os.environ.get('KUBERNETES_NAMESPACE', 'local')}")
    print(time.strftime("%a %d %b %Y %H:%M:%S %Z"))
    spark.stop()


if __name__ == "__main__":
    main()
