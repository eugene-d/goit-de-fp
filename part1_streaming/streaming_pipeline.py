import shutil
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, IntegerType
from configs import (
    JDBC_URL, JDBC_PROPS, KAFKA_BOOTSTRAP_SERVERS,
    INPUT_TOPIC, OUTPUT_TOPIC, OUTPUT_TABLE,
    CHECKPOINT_DIR, JDBC_DRIVER,
)

EVENT_SCHEMA = StructType([
    StructField("edition", StringType()),
    StructField("edition_id", IntegerType()),
    StructField("country_noc", StringType()),
    StructField("sport", StringType()),
    StructField("event", StringType()),
    StructField("result_id", IntegerType()),
    StructField("athlete", StringType()),
    StructField("athlete_id", IntegerType()),
    StructField("pos", StringType()),
    StructField("medal", StringType()),
    StructField("isTeamSport", StringType()),
])


def read_mysql_table(spark, table):
    return spark.read.jdbc(url=JDBC_URL, table=table, properties=JDBC_PROPS)


def clean_bio(bio_df):
    return (
        bio_df
        .withColumn("height", F.trim(F.col("height")).cast("double"))
        .withColumn("weight", F.trim(F.col("weight")).cast("double"))
        .filter(F.col("height").isNotNull() & F.col("weight").isNotNull())
        .select("athlete_id", "sex", "height", "weight")
    )


def publish_events_to_kafka(events_df):
    # Етап 3.а): запис у вхідний Kafka-топік
    (
        events_df
        .selectExpr("CAST(result_id AS STRING) AS key",
                     "to_json(struct(*)) AS value")
        .write
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("topic", INPUT_TOPIC)
        .save()
    )
    print(f"Published events to Kafka topic '{INPUT_TOPIC}'")


def read_events_stream(spark):
    # Етап 3.б): зчитування з Kafka як стрім
    raw = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", INPUT_TOPIC)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", "50000")
        .option("failOnDataLoss", "false")
        .load()
    )
    return (
        raw
        .select(F.from_json(F.col("value").cast("string"), EVENT_SCHEMA).alias("data"))
        .select("data.*")
    )


def aggregate(events_stream, bio_df):
    # Етап 4: join
    joined = events_stream.join(bio_df, on="athlete_id", how="inner")
    # Етап 5: avg
    return (
        joined
        .groupBy("sport", "medal", "sex", "country_noc")
        .agg(
            F.avg("height").alias("avg_height"),
            F.avg("weight").alias("avg_weight"),
        )
        .withColumn("timestamp", F.current_timestamp())
    )


def write_batch(batch_df, batch_id):
    batch_df.persist()
    row_count = batch_df.count()
    if row_count == 0:
        batch_df.unpersist()
        return

    # Етап 6.а): запис у вихідний Kafka-топік
    (
        batch_df
        .selectExpr("to_json(struct(*)) AS value")
        .write
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("topic", OUTPUT_TOPIC)
        .save()
    )

    # Етап 6.б): запис у MySQL-таблицю
    (
        batch_df.write
        .format("jdbc")
        .option("url", JDBC_URL)
        .option("driver", JDBC_DRIVER)
        .option("dbtable", OUTPUT_TABLE)
        .option("user", JDBC_PROPS["user"])
        .option("password", JDBC_PROPS["password"])
        .mode("append")
        .save()
    )

    print(f"Batch {batch_id}: {row_count} rows")
    batch_df.show(truncate=False)
    batch_df.unpersist()


def main():
    spark = (SparkSession.builder
             .appName("streaming_pipeline")
             .config("spark.sql.shuffle.partitions", "4")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    # Етап 1: зчитування athlete_bio з MySQL
    bio_df = read_mysql_table(spark, "athlete_bio")
    bio_df.show()

    # Етап 2: фільтрація невалідних height/weight
    clean_bio_df = clean_bio(bio_df).cache()
    print(f"Bio rows after filter: {clean_bio_df.count()}")
    clean_bio_df.show(5)

    # Етап 3: запис athlete_event_results у Kafka та зчитування як стрім
    events_df = read_mysql_table(spark, "athlete_event_results")
    publish_events_to_kafka(events_df)
    events_stream = read_events_stream(spark)

    # Етап 4 + 5: join та агрегація
    agg_stream = aggregate(events_stream, clean_bio_df)

    # Етап 6: стрімінговий вивід через forEachBatch
    shutil.rmtree(CHECKPOINT_DIR, ignore_errors=True)

    query = (
        agg_stream
        .writeStream
        .outputMode("update")
        .foreachBatch(write_batch)
        .option("checkpointLocation", CHECKPOINT_DIR)
        .trigger(processingTime="10 seconds")
        .start()
    )

    query.awaitTermination()


if __name__ == "__main__":
    main()
