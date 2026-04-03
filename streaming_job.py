from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *

spark = SparkSession.builder \
    .appName("StreamingApp") \
    .getOrCreate()

# Schema
schema = StructType([
    StructField("user_id", IntegerType()),
    StructField("event", StringType()),
    StructField("amount", DoubleType()),
    StructField("timestamp", TimestampType())
])

# Read Kafka
df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "events") \
    .load()

json_df = df.selectExpr("CAST(value AS STRING)")

parsed = json_df.select(
    from_json(col("value"), schema).alias("data")
).select("data.*")

# Aggregation: doanh thu theo window
agg = parsed \
    .withWatermark("timestamp", "1 minute") \
    .groupBy(
        window(col("timestamp"), "30 seconds"),
        col("event")
    ) \
    .agg(
        count("*").alias("event_count"),
        sum("amount").alias("total_amount")
    )

# Write to PostgreSQL
def write_to_postgres(batch_df, batch_id):
    batch_df.write \
        .format("jdbc") \
        .option("url", "jdbc:postgresql://localhost:5432/streaming") \
        .option("dbtable", "metrics") \
        .option("user", "spark") \
        .option("password", "spark") \
        .mode("append") \
        .save()

query = agg.writeStream \
    .foreachBatch(write_to_postgres) \
    .outputMode("update") \
    .option("checkpointLocation", "/tmp/checkpoint") \
    .start()

query.awaitTermination()