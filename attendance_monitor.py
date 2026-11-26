from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, from_utc_timestamp,
    to_timestamp, date_format, when, lit
)
from pyspark.sql.types import StructType, StructField, IntegerType, StringType

schema = StructType([
    StructField("eventId", IntegerType(), True),
    StructField("studentId", StringType(), True),
    StructField("eventType", StringType(), True),
    StructField("department", StringType(), True),
    StructField("eventTime", StringType(), True)
])

spark = SparkSession.builder \
    .appName("CampusAttendanceMonitor") \
    .config("spark.sql.session.timeZone", "UTC") \
    .config(
        "spark.jars.packages",
        "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3"
    ) \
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

attendance = parsed_events \
    .filter(col("eventType") == "check-in") \
    .withColumn("utc_time", to_timestamp(col("eventTime"))) \
    .filter(col("utc_time").isNotNull()) \
    .withColumn(
        "campus_time",
        from_utc_timestamp(col("utc_time"), "Africa/Algiers")
    )

attendance_status = attendance.withColumn(
    "status",
    when(
        date_format(col("campus_time"), "HH:mm:ss") <= lit("08:15:00"),
        "On Time"
    ).otherwise("Late")
)

results = attendance_status.select(
    "studentId",
    "department",
    date_format(
        col("campus_time"), "yyyy-MM-dd HH:mm:ss"
    ).alias("eventTime"),
    "status"
)

query = results.writeStream \
    .outputMode("append") \
    .format("console") \
    .option("truncate", "false") \
    .option(
        "checkpointLocation",
        "file:///mnt/c/Users/DELL/Documents/tp06-stream-processing/checkpoint/task5-attendance-final"
    ) \
    .trigger(processingTime="10 seconds") \
    .start()

query.awaitTermination()
