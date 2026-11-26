import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, to_timestamp, window
from pyspark.sql.types import StructType, StructField, IntegerType, StringType

delay = sys.argv[1]

schema = StructType([
    StructField("eventId", IntegerType(), True),
    StructField("studentId", StringType(), True),
    StructField("eventType", StringType(), True),
    StructField("department", StringType(), True),
    StructField("eventTime", StringType(), True)
])

spark = SparkSession.builder \
    .appName("WatermarkExperiment") \
    .config("spark.sql.session.timeZone", "Africa/Algiers") \
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3") \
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

checkins = parsed \
    .withColumn("event_ts", to_timestamp(col("eventTime"))) \
    .filter(col("event_ts").isNotNull()) \
    .filter(col("eventType") == "check-in")

counts = checkins \
    .withWatermark("event_ts", delay) \
    .groupBy(window(col("event_ts"), "1 minute"), col("department")) \
    .count()

checkpoint = delay.replace(" ", "")

query = counts.writeStream \
    .outputMode("append") \
    .format("console") \
    .option("truncate", "false") \
    .option(
        "checkpointLocation",
        f"file:///mnt/c/Users/DELL/Documents/tp06-stream-processing/checkpoint/watermark-{checkpoint}"
    ) \
    .trigger(processingTime="10 seconds") \
    .start()

query.awaitTermination()
