import os
import sys

# --- THE FIX: SET DEPENDENCIES BEFORE IMPORTING SPARK ---
# We force the packages into the shell environment variable.
# This ensures they are loaded by the JVM at the very start.
# Note: "pyspark-shell" at the end is required for this to work in notebooks.
os.environ['PYSPARK_SUBMIT_ARGS'] = (
    '--packages org.apache.hadoop:hadoop-aws:3.3.4,'
    'com.amazonaws:aws-java-sdk-bundle:1.12.262,'
    'org.postgresql:postgresql:42.5.4 '
    'pyspark-shell'
)

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_date, sum as _sum

def main():
    print("--- Starting ETL Job (Environment Fix) ---")

    # 1. Initialize Spark
    # NOTE: We REMOVED the .config("spark.jars.packages") line
    # because we handled it above in os.environ.
    spark = SparkSession.builder \
        .appName("TaxiRevenueETL") \
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000") \
        .config("spark.hadoop.fs.s3a.access.key", "minioadmin") \
        .config("spark.hadoop.fs.s3a.secret.key", "minioadmin") \
        .config("spark.hadoop.fs.s3a.path.style.access", "true") \
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
        .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    # 2. READ (Extract from MinIO)
    print("Reading from Data Lake (MinIO)...")
    try:
        df_raw = spark.read.parquet("s3a://datalake/raw/yellow_tripdata_2024-01.parquet")
        print(f"Raw data loaded. Row count: {df_raw.count()}")
    except Exception as e:
        print(f"Error reading from MinIO: {e}")
        # Common error: If the file doesn't exist, checking the path
        print("Tip: Did you run 01_ingest.py first?")
        sys.exit(1)

    # 3. TRANSFORM
    print("Transforming data...")
    df_revenue = df_raw \
        .withColumn("pickup_date", to_date(col("tpep_pickup_datetime"))) \
        .groupBy("pickup_date") \
        .agg(_sum("total_amount").alias("daily_revenue")) \
        .orderBy("pickup_date")

    # 4. WRITE (Load to Postgres)
    print("Loading to Postgres...")
    
    jdbc_url = "jdbc:postgresql://postgres:5432/warehouse"
    db_props = {
        "user": "admin",
        "password": "password",
        "driver": "org.postgresql.Driver"
    }

    try:
        df_revenue.write.jdbc(
            url=jdbc_url,
            table="public.daily_revenue",
            mode="overwrite",
            properties=db_props
        )
        print("Success! Data loaded to Postgres.")
    except Exception as e:
        print(f"Error writing to Postgres: {e}")
    
    spark.stop()

if __name__ == "__main__":
    main()