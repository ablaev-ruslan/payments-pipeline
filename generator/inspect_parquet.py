import pandas as pd 

df = pd.read_parquet("data/history/events_0000.parquet")  
print(len(df)) 
print(df.dtypes) 
print("unique event_id:", df["event_id"].nunique())  
print("duplicates:", len(df) - df["event_id"].nunique()) 
print(df.groupby("provider")["status"].apply(lambda s: (s == "approved").mean())) 