from pyspark.sql import SparkSession 

spark = (
    SparkSession.builder
    .appName("check")
    .master("local[4]") 
    .config("spark.driver.memory", "4g")  
    .config("spark.sql.shuffle.partitions", "8") 
    .getOrCreate()
)

df = spark.read.parquet("data/history")
print("rows:", df.count())
df.printSchema() 
spark.stop()