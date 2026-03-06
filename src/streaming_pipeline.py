from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, window, to_timestamp
from pyspark.sql.types import StructType, StructField, StringType, DoubleType


def main() -> None:
    base_dir = Path(__file__).resolve().parent.parent
    stream_input = str(base_dir / "stream_input")
    checkpoint_dir = str(base_dir / "checkpoint")

    spark = SparkSession.builder.appName("Streaming Analytics Pipeline").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    schema = StructType([
        StructField("event_time", StringType(), True),
        StructField("user_id", StringType(), True),
        StructField("event_type", StringType(), True),
        StructField("page", StringType(), True),
        StructField("value", DoubleType(), True),
    ])

    raw_stream = spark.readStream.schema(schema).json(stream_input)

    cleaned_stream = (
        raw_stream
        .withColumn("event_ts", to_timestamp(col("event_time")))
        .dropna(subset=["event_ts", "user_id", "event_type"])
    )

    agg_stream = (
        cleaned_stream.groupBy(window(col("event_ts"), "10 seconds"), col("event_type"))
        .count()
        .orderBy("window")
    )

    query = (
        agg_stream.writeStream
        .outputMode("complete")
        .format("console")
        .option("truncate", False)
        .option("checkpointLocation", checkpoint_dir)
        .start()
    )

    query.awaitTermination(30)
    query.stop()
    spark.stop()


if __name__ == "__main__":
    main()
