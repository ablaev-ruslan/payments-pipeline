from pyspark.sql import SparkSession  
from cleaning import is_valid, add_event_date


spark = (
    SparkSession.builder
    .appName("clean_history") 
    .master("local[4]") 
    .config("spark.driver.memory", "4g") 
    .config("spark.sql.shuffle.partitions", "8")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)

raw = spark.read.parquet("data/history")  
raw_count = raw.count()

valid = raw.filter(is_valid())  # is_valid теперь функция, поэтому со скобками
rejected = raw.filter(~is_valid())  # то же условие с отрицанием: всё, что не прошло проверку

rejected.write.mode("overwrite").parquet("data/rejected")  

deduped = valid.dropDuplicates(["event_id"])  

clean = add_event_date(deduped)
(
    clean.repartition("event_date")
    .write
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