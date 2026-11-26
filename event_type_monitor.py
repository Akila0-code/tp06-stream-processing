
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import (
    StructType, StructField, IntegerType, StringType
)

schema = StructType([
    StructField("eventId", IntegerType(), True),
    StructField("studentId", StringType(), True),
    StructField("eventType", StringType(), True),
    StructField("department", StringType(), True),
    StructField("eventTime", StringType(), True)
])

spark = SparkSession.builder \
    .appName("CampusEventTypeMonitor") \
    .config(
        "spark.jars.packages",
        "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3"
    ) \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

events = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9094") \
    .option("subscribe", "campus-events") \
    .option("startingOffsets", "latest") \
    .load()

parsed = events.select(
    from_json(col("value").cast("string"), schema).alias("data")
).select("data.*")

counts = parsed \
    .filter(col("eventType").isNotNull()) \
    .groupBy("eventType", "department") \
    .count()

query = counts.writeStream \
    .outputMode("update") \
    .format("console") \
    .option("truncate", "false") \
    .option(
        "checkpointLocation",
        "file:///mnt/c/Users/DELL/Documents/tp06-stream-processing/checkpoint/event-type-monitor-tp06"
    ) \
    .start()

query.awaitTermination()
