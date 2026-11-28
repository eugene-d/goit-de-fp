import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, col, current_timestamp
from config import DATA_DIR


def main():
    # Етап 3: silver_to_gold
    spark = SparkSession.builder.appName("silver_to_gold").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    bio = spark.read.parquet(os.path.join(DATA_DIR, "silver", "athlete_bio"))
    events = spark.read.parquet(os.path.join(DATA_DIR, "silver", "athlete_event_results"))

    bio = (
        bio.withColumn("height", col("height").cast("double"))
        .withColumn("weight", col("weight").cast("double"))
        .filter(col("height").isNotNull() & col("weight").isNotNull())
    )
    bio = bio.select("athlete_id", "sex", "height", "weight")

    joined = events.join(bio, on="athlete_id", how="inner")

    result = (
        joined.groupBy("sport", "medal", "sex", "country_noc")
        .agg(
            avg("height").alias("avg_height"),
            avg("weight").alias("avg_weight"),
        )
        .withColumn("timestamp", current_timestamp())
    )

    gold_dir = os.path.join(DATA_DIR, "gold", "avg_stats")
    result.write.mode("overwrite").parquet(gold_dir)
    print("# Етап 3: silver_to_gold")
    print(f"Rows: {result.count()}")
    result.show(20, truncate=False)

    spark.stop()


if __name__ == "__main__":
    main()
