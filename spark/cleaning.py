from pyspark.sql import functions as F

VALID_TYPES = ["authorization", "capture", "refund", "chargeback"]  


def is_valid():  
    return (
        F.col("transaction_id").isNotNull()
        & F.col("event_id").isNotNull()
        & (F.col("amount") > 0)
        & F.col("event_type").isin(VALID_TYPES)
        & F.col("event_time").isNotNull()
    )


def add_event_date(df):
    return df.withColumn("event_date", F.to_date("event_time"))