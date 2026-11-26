from pyspark.sql import SparkSession
import time

spark = SparkSession.builder \
    .appName("CampusRateExperiment") \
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

def process_batch(batch_df, batch_id):
    start = time.time()
    count = batch_df.count()
    elapsed = time.time() - start

    rate = count / elapsed if elapsed > 0 else 0

    print("--------------------------------")
    print("Batch:", batch_id)
    print("Events processed:", count)
    print("Processing time:", round(elapsed, 2), "seconds")
    print("Processing rate:", round(rate, 2), "events/second")
    print("--------------------------------")

query = kafka_stream.writeStream \
    .foreachBatch(process_batch) \
    .option(
        "checkpointLocation",
        "file:///mnt/c/Users/DELL/Documents/tp06-stream-processing/checkpoint/rate-experiment-100"
    ) \
    .trigger(processingTime="5 seconds") \
    .start()

query.awaitTermination()


