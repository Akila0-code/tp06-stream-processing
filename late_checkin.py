
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, to_timestamp, date_format, when
from pyspark.sql.types import StructType, StructField, IntegerType, StringType

schema = StructType([
    StructField("eventId", IntegerType(), True),
    StructField("studentId", StringType(), True),
    StructField("eventType", StringType(), True),
    StructField("department", StringType(), True),
    StructField("eventTime", StringType(), True)
])

spark = SparkSession.builder \
    .appName("CampusLateCheckin") \
    .config("spark.sql.session.timeZone", "Africa/Algiers") \
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

kafka_stream = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9094") \
    .option("subscribe", "campus-events") \
    .option("startingOffsets", "earliest") \
    .load()

events = kafka_stream.selectExpr("CAST(value AS STRING) AS value")

parsed_events = events.select(
    from_json(col("value"), schema).alias("data")
).select("data.*")

checkins = parsed_events \
    .withColumn("event_ts", to_timestamp(col("eventTime"))) \
    .filter(col("event_ts").isNotNull()) \
    .filter(col("eventType") == "check-in")

results = checkins.withColumn(
    "status",
    when(
        date_format(col("event_ts"), "HH:mm:ss") > "08:15:00",
        "Late"
    ).otherwise("On Time")
).select(
    "studentId",
    "department",
    "eventTime",
    "status"
)

query = results.writeStream \
    .outputMode("append") \
    .format("console") \
    .option("truncate", "false") \
    .option(
        "checkpointLocation",
        "file:///mnt/c/Users/DELL/Documents/tp06-stream-processing/checkpoint/late-checkins"
    ) \
    .trigger(processingTime="30 seconds") \
    .start()

query.awaitTermination()
