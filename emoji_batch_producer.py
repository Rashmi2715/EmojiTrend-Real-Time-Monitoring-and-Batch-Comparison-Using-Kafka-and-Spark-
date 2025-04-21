from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_json, struct, rank, date_trunc, current_timestamp, expr
from pyspark.sql.window import Window as W
import sys

# Accept user input for window size
print("Choose window duration:")
print("1 - 1 hour")
print("2 - 30 minutes")
print("3 - 10 minutes")
print("4 - 6 hours")

choice = input("Enter choice (1-4): ").strip()

# Valid choices mapped to window unit for truncation
window_unit_map = {
    "1": "hour",
    "2": "minute",
    "3": "minute",
    "4": "hour"
}

# Duration expression for calculating the interval
interval_expr_map = {
    "1": "1 HOUR",
    "2": "30 MINUTE",
    "3": "10 MINUTE",
    "4": "6 HOUR"
}

if choice not in window_unit_map:
    print("❌ Invalid choice.")
    sys.exit(1)

window_duration = window_unit_map[choice]
interval_expr = interval_expr_map[choice]
print(f"🕐 Running batch with window duration: {interval_expr}")

# Initialize Spark session
spark = SparkSession.builder \
    .appName("EmojiBatchFromDB") \
    .master("local[*]") \
    .config("spark.jars.packages",
            "org.postgresql:postgresql:42.7.2,"
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# PostgreSQL connection properties
jdbc_url = "jdbc:postgresql://localhost:5432/emoji_stream_db"
db_properties = {
    "user": "rashmi",
    "password": "2715",
    "driver": "org.postgresql.Driver"
}

# Read from PostgreSQL table
emoji_df = spark.read \
    .jdbc(url=jdbc_url, table="emoji_reactions", properties=db_properties) \
    .withColumn("timestamp", col("timestamp").cast("timestamp"))

# Filter out rows with NULL timestamps
emoji_df = emoji_df.filter(col("timestamp").isNotNull())

# Get current timestamp and subtract window duration dynamically
current_time = current_timestamp()
current_time_value = spark.sql("SELECT current_timestamp()").collect()[0][0]
print(f"🕒 Current time: {current_time_value}")

# Define dynamic start time
start_time_expr = f"current_timestamp() - INTERVAL {interval_expr}"
start_time = expr(start_time_expr)

# Evaluate the start time for printing
start_time_value = spark.sql(f"SELECT {start_time_expr}").collect()[0][0]
print(f"🕒 Start time for the window: {start_time_value}")

# Filter data to records within the selected window
emoji_df = emoji_df.filter(col("timestamp").between(start_time, current_time))

# Check if there's data
if emoji_df.count() == 0:
    print(f"❌ No data available for the last {interval_expr}.")
    sys.exit(1)

# Truncate timestamp to align by window
emoji_df = emoji_df.withColumn("window_start", date_trunc(window_duration, col("timestamp")))

# Aggregate by emoji and window
aggregated_df = emoji_df.groupBy("window_start", "emoji").count()

# Rank emojis per window
ranked_df = aggregated_df.withColumn(
    "rank",
    rank().over(
        W.partitionBy("window_start").orderBy(col("count").desc())
    )
)

# Select top emojis
top_emoji_df = ranked_df.filter(col("rank") == 1).drop("rank")

# Prepare for Kafka
output_df = top_emoji_df.select(
    col("emoji"),
    col("count"),
    col("window_start").alias("time_window")
).withColumn("value", to_json(struct("emoji", "count", "time_window"))) \
 .selectExpr("CAST(value AS STRING) AS value")

# Write to Kafka
output_df.write \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("topic", "emoji_batch_results") \
    .save()

print(f"✅ Top emoji(s) for the last {interval_expr} pushed to Kafka.")
