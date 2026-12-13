from pyspark.sql import SparkSession  # точка входа в Spark

spark = (
    SparkSession.builder
    .appName("repack_for_bq")  
    .master("local[4]") 
    .config("spark.driver.memory", "4g")  
    .config("spark.sql.shuffle.partitions", "12")  
    .getOrCreate()
)

df = spark.read.parquet("data/clean")  

(
    df.repartition(12) 
    .write
    .mode("overwrite")  # 
    .parquet("data/bq_load") 
)

print("files written:", 12)
spark.stop()