
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, window, to_timestamp
from pyspark.sql.types import StructType, StructField, IntegerType, StringType

schema = StructType([
    StructField("eventId", IntegerType(), True),
    StructField("studentId", StringType(), True),
    StructField("eventType", StringType(), True),
    StructField("department", StringType(), True),
    StructField("eventTime", StringType(), True)
])

spark = SparkSession.builder \
    .appName("CampusRealTimeAnalytics") \
    .config("spark.sql.session.timeZone", "Africa/Algiers") \
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

kafka_stream = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9094") \
    .option("subscribe", "campus-events") \
    .option("startingOffsets", "latest") \
    .load()

events = kafka_stream.selectExpr("CAST(value AS STRING)")

parsed_events = events.select(
    from_json(col("value"), schema).alias("data")
).select("data.*")

clean_events = parsed_events \
    .withColumn("event_ts", to_timestamp(col("eventTime"))) \
    .filter(col("event_ts").isNotNull())

checkins = clean_events.filter(col("eventType") == "check-in")

windowed_counts = checkins \
    .withWatermark("event_ts", "30 seconds") \
    .groupBy(
        window(col("event_ts"), "2 minutes", "1 minute"),
        col("department")
    ) \
    .count()

query = windowed_counts.writeStream \
    .outputMode("update") \
    .format("console") \
    .option("truncate", "false") \
    .option("checkpointLocation", "file:///mnt/c/Users/DELL/Documents/tp06-stream-processing/checkpoint/task4-late-30s") \
    .trigger(processingTime="5 seconds") \
    .start()

query.awaitTermination()
