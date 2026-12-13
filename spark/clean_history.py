from pyspark.sql import SparkSession  
from pyspark.sql import functions as F  

spark = (
    SparkSession.builder
    .appName("clean_history") 
    .master("local[4]") 
    .config("spark.driver.memory", "4g") 
    .config("spark.sql.shuffle.partitions", "8")  
    .getOrCreate()
)

VALID_TYPES = ["authorization", "capture", "refund", "chargeback"]

raw = spark.read.parquet("data/history")  
raw_count = raw.count()

is_valid = (
    F.col("transaction_id").isNotNull() 
    & F.col("event_id").isNotNull() 
    & (F.col("amount") > 0)  
    & F.col("event_type").isin(VALID_TYPES) 
    & F.col("event_time").isNotNull() 
)  

valid = raw.filter(is_valid)  
rejected = raw.filter(~is_valid)  

rejected.write.mode("overwrite").parquet("data/rejected")  

deduped = valid.dropDuplicates(["event_id"])  

clean = deduped.withColumn("event_date", F.to_date("event_time"))
(
    clean.repartition("event_date")
    .write
    .mode("overwrite")
    .partitionBy("event_date")
    .parquet("data/clean")
)

(
    clean.write
    .mode("overwrite") 
    .partitionBy("event_date")  
    .parquet("data/clean") 
)

valid_count = valid.count() 
clean_count = spark.read.parquet("data/clean").count() 

print("raw:", raw_count)
print("rejected:", raw_count - valid_count)
print("duplicates removed:", valid_count - clean_count)
print("clean:", clean_count)

spark.stop() 