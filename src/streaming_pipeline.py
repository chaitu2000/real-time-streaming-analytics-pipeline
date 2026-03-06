from pyspark.sql import SparkSession
import os
import json


def load_events_from_json_folder(folder_path: str):
    events = []

    for file_name in sorted(os.listdir(folder_path)):
        if file_name.endswith(".json"):
            full_path = os.path.join(folder_path, file_name)
            with open(full_path, "r", encoding="utf-8") as f:
                for line in f:
                    line = line.strip()
                    if line:
                        events.append(json.loads(line))

    return events


def main():
    spark = (
        SparkSession.builder
        .appName("Streaming Analytics Pipeline")
        .master("local[2]")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    input_path = "../stream_input"
    events = load_events_from_json_folder(input_path)

    df = spark.createDataFrame(events)

    print("===== Raw Streaming Events =====")
    df.show(truncate=False)

    agg_df = (
    df.groupBy("page", "event_type")
    .count()
    .orderBy("page", "event_type")
)
    

    print("===== Aggregated Streaming Output =====")
    agg_df.show(truncate=False)

    os.makedirs("../docs", exist_ok=True)
    agg_df.toPandas().to_csv("../docs/streaming_results.csv", index=False)

    print("Streaming pipeline completed successfully.")
    spark.stop()


if __name__ == "__main__":
    main()