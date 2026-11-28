import os
import re
from pyspark.sql import SparkSession
from pyspark.sql.functions import udf
from pyspark.sql.types import StringType
from config import DATA_DIR, TABLES
SKIP_CLEAN_COLS = {"height", "weight", "athlete_id", "edition_id", "result_id"}


def clean_text(text):
    if text is None:
        return None
    return re.sub(r'[^a-zA-Z0-9,.\\"\']', '', str(text))


clean_text_udf = udf(clean_text, StringType())


def process_table(spark, table):
    # Етап 2: bronze_to_silver
    bronze_dir = os.path.join(DATA_DIR, "bronze", table)
    silver_dir = os.path.join(DATA_DIR, "silver", table)

    df = spark.read.parquet(bronze_dir)

    for col_name in df.columns:
        if col_name not in SKIP_CLEAN_COLS and isinstance(df.schema[col_name].dataType, StringType):
            df = df.withColumn(col_name, clean_text_udf(df[col_name]))

    df = df.dropDuplicates()

    df.write.mode("overwrite").parquet(silver_dir)
    print(f"# Етап 2: bronze_to_silver — {table}")
    print(f"Rows: {df.count()}")
    df.show(20, truncate=False)


def main():
    spark = SparkSession.builder.appName("bronze_to_silver").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    for table in TABLES:
        process_table(spark, table)
    spark.stop()


if __name__ == "__main__":
    main()
