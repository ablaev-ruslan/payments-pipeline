from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, DoubleType  # типы для схемы JSON

from cleaning import is_valid, add_event_date

KAFKA_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3" 

spark = (
    SparkSession.builder
    .appName("stream_clean") 
    .master("local[4]")
    .config("spark.driver.memory", "4g")
    .config("spark.sql.shuffle.partitions", "8")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.jars.packages", KAFKA_PACKAGE)
    .getOrCreate()
)

SCHEMA = StructType([
    StructField("event_id", StringType()),
    StructField("transaction_id", StringType()), 
    StructField("event_type", StringType()),
    StructField("merchant_id", StringType()),
    StructField("provider", StringType()),
    StructField("country", StringType()), 
    StructField("mcc", StringType()), 
    StructField("card_bin", StringType()), 
    StructField("amount", DoubleType()), 
    StructField("currency", StringType()),
    StructField("status", StringType()),
    StructField("decline_reason", StringType()),
    StructField("latency_ms", DoubleType()),
    StructField("event_time", StringType()),
])

raw = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "payment_events")
    .option("startingOffsets", "earliest")
    .load()
)

parsed = (
    raw.select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("e"))
    .select("e.*")
    .withColumn("event_time", F.col("event_time").cast("timestamp"))
)

clean = add_event_date(
    parsed.filter(is_valid()) 
    .dropDuplicates(["event_id"])
)

query = (
    clean.repartition("event_date")
    .writeStream
    .format("parquet")
    .option("path", "data/stream_clean")
    .option("checkpointLocation", "data/checkpoints/stream_clean")
    .partitionBy("event_date")
    .trigger(availableNow=True)
    .start()  # запустить
)
query.awaitTermination()

print("clean rows:", spark.read.parquet("data/stream_clean").count())

spark.stop()