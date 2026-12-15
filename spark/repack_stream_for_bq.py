from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("repack_stream_for_bq")
    .master("local[2]")
    .config("spark.driver.memory", "2g")
    .getOrCreate()
)

df = spark.read.parquet("data/stream_clean")

df.printSchema()

count = df.count() 

(
    df.coalesce(1)
    .write
    .mode("overwrite") 
    .parquet("data/stream_bq_load") 
)

print("rows:", count)

spark.stop()