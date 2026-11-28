import os
import requests
from pyspark.sql import SparkSession
from config import DATA_DIR, TABLES

FTP_URL = "https://ftp.goit.study/neoversity/"


def download_data(table):
    landing_dir = os.path.join(DATA_DIR, "landing")
    os.makedirs(landing_dir, exist_ok=True)
    local_path = os.path.join(landing_dir, f"{table}.csv")
    url = FTP_URL + table + ".csv"
    print(f"Downloading {url}")
    response = requests.get(url)
    if response.status_code == 200:
        with open(local_path, "wb") as f:
            f.write(response.content)
        print(f"Saved to {local_path}")
    else:
        raise Exception(f"Download failed: {response.status_code}")
    return local_path


def csv_to_bronze(spark, table, csv_path):
    # Етап 1: landing_to_bronze
    bronze_dir = os.path.join(DATA_DIR, "bronze", table)
    df = spark.read.csv(csv_path, header=True, multiLine=True)
    df = df.toDF(*[c.lstrip("﻿").strip() for c in df.columns])
    df.write.mode("overwrite").parquet(bronze_dir)
    print(f"# Етап 1: landing_to_bronze — {table}")
    print(f"Rows: {df.count()}")
    df.show(truncate=False)


def main():
    spark = SparkSession.builder.appName("landing_to_bronze").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    for table in TABLES:
        csv_path = download_data(table)
        csv_to_bronze(spark, table, csv_path)
    spark.stop()


if __name__ == "__main__":
    main()
