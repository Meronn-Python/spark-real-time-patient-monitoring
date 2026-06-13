from typing import Set, Tuple

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    avg,
    col,
    count,
    from_json,
    lag,
    round as spark_round,
    to_timestamp,
    unix_timestamp,
    window,
)
from pyspark.sql.types import (
    IntegerType,
    StringType,
    StructField,
    StructType,
)
from pyspark.sql.window import Window


# Configuration
SOCKET_HOST = "127.0.0.1"
SOCKET_PORT = 9999

WINDOW_DURATION = "2 minutes"
WATERMARK_DELAY = "5 minutes"
ALERT_THRESHOLD = 100.0
TRIGGER_INTERVAL = "3 seconds"

# Track alerts already displayed
emitted_alerts: Set[Tuple[str, str, str]] = set()


# Create the Spark session
spark = (
    SparkSession.builder
    .appName("HospitalPatientMonitoringSocket")
    .master("local[*]")
    .config("spark.sql.shuffle.partitions", "4")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")


# Define the incoming JSON structure
patient_json_schema = StructType([
    StructField("event_id", IntegerType(), True),
    StructField("patient_id", StringType(), True),
    StructField("event_time", StringType(), True),
    StructField("heart_rate", IntegerType(), True),
])

raw_socket_stream = (
    spark.readStream
    .format("socket")
    .option("host", SOCKET_HOST)
    .option("port", SOCKET_PORT)
    .load()
)

patient_stream = (
    raw_socket_stream
    .select(
        from_json(
            col("value"),
            patient_json_schema,
        ).alias("record")
    )
    .select("record.*")
    .withColumn(
        "event_time",
        to_timestamp(
            col("event_time"),
            "yyyy-MM-dd HH:mm:ss",
        ),
    )
)


clean_stream = (
    patient_stream
    .filter(
        col("event_id").isNotNull()
        & col("patient_id").isNotNull()
        & col("event_time").isNotNull()
        & col("heart_rate").isNotNull()
        & (col("heart_rate") > 0)
    )
)


# Calculate the average heart rate in 2-minute windows
windowed_heart_rate = (
    clean_stream
    .withWatermark(
        "event_time",
        WATERMARK_DELAY,
    )
    .groupBy(
        window(
            col("event_time"),
            WINDOW_DURATION,
        ),
        col("patient_id"),
    )
    .agg(
        spark_round(
            avg("heart_rate"),
            2,
        ).alias("avg_heart_rate"),
        count("*").alias("reading_count"),
    )
)


high_heart_rate_windows = (
    windowed_heart_rate
    .filter(
        col("avg_heart_rate") > ALERT_THRESHOLD
    )
)


# Detect two consecutive elevated windows
def detect_consecutive_windows(
    batch_df,
    batch_id: int,
) -> None:
    if batch_df.limit(1).count() == 0:
        print(
            f"\nMicro-batch {batch_id}: "
            "no elevated 2-minute windows."
        )
        return

    flattened = (
        batch_df
        .select(
            col("patient_id"),
            col("window.start").alias(
                "window_start"
            ),
            col("window.end").alias(
                "window_end"
            ),
            col("avg_heart_rate"),
            col("reading_count"),
        )
    )

    patient_window = (
        Window
        .partitionBy("patient_id")
        .orderBy("window_start")
    )

    compared = (
        flattened
        .withColumn(
            "previous_window_start",
            lag("window_start", 1)
            .over(patient_window),
        )
        .withColumn(
            "previous_avg_heart_rate",
            lag("avg_heart_rate", 1)
            .over(patient_window),
        )
    )

    clinical_alerts = (
        compared
        .filter(
            col("previous_window_start").isNotNull()
        )
        .filter(
            (
                unix_timestamp("window_start")
                - unix_timestamp(
                    "previous_window_start"
                )
            )
            == 120
        )
        .select(
            col("patient_id"),
            col("previous_window_start"),
            col("window_start").alias(
                "current_window_start"
            ),
            col("previous_avg_heart_rate").alias(
                "previous_avg_hr"
            ),
            col("avg_heart_rate").alias(
                "current_avg_hr"
            ),
        )
        .orderBy(
            "patient_id",
            "current_window_start",
        )
    )

    alert_rows = clinical_alerts.collect()
    new_alert_rows = []

    for row in alert_rows:
        alert_key = (
            row["patient_id"],
            str(row["previous_window_start"]),
            str(row["current_window_start"]),
        )

        if alert_key not in emitted_alerts:
            emitted_alerts.add(alert_key)
            new_alert_rows.append(
                (
                    row["patient_id"],
                    row["previous_window_start"],
                    row["current_window_start"],
                    float(row["previous_avg_hr"]),
                    float(row["current_avg_hr"]),
                    "SUSTAINED_HIGH_HR",
                )
            )

    high_window_count = flattened.count()

    print()
    print("=" * 88)
    print(f"MICRO-BATCH {batch_id}")
    print(
        "Total elevated two-minute windows in "
        f"the complete result table: {high_window_count}"
    )
    print("=" * 88)

    if not new_alert_rows:
        print(
            "No new sustained clinical alert "
            "in this micro-batch."
        )
        return

    alert_schema = (
        "patient_id string, "
        "previous_window_start timestamp, "
        "current_window_start timestamp, "
        "previous_avg_hr double, "
        "current_avg_hr double, "
        "alert string"
    )

    new_alert_df = spark.createDataFrame(
        new_alert_rows,
        schema=alert_schema,
    )

    print()
    print("CLINICAL ALERT")
    print(
        "The patient's average heart rate exceeded "
        "100 bpm in two consecutive 2-minute windows."
    )

    new_alert_df.show(
        n=100,
        truncate=False,
    )


# Start the streaming query
query = (
    high_heart_rate_windows
    .writeStream
    .outputMode("complete")
    .foreachBatch(detect_consecutive_windows)
    .trigger(processingTime=TRIGGER_INTERVAL)
    .start()
)

print()
print("Hospital patient monitoring started.")
print(
    f"Connecting to socket: "
    f"{SOCKET_HOST}:{SOCKET_PORT}"
)
print(
    "Alert rule: average HR > 100 bpm in two "
    "consecutive 2-minute windows."
)
print("Press Ctrl+C to stop.")
print()

# Keep the application running until it is stopped
try:
    query.awaitTermination()
except KeyboardInterrupt:
    print("\nStopping streaming query...")
    query.stop()
finally:
    spark.stop()
