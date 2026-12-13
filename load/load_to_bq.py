import glob  # поиск файлов по шаблону

from google.cloud import bigquery  

PROJECT = "myproject1-233717" 
TABLE = f"{PROJECT}.raw.payment_events"  
FOLDER = "data/bq_load" 

client = bigquery.Client(project=PROJECT)  

files = sorted(glob.glob(f"{FOLDER}/part-*.parquet"))
print("files to load:", len(files))

for i, path in enumerate(files): 
    disposition = (
        bigquery.WriteDisposition.WRITE_TRUNCATE if i == 0  
        else bigquery.WriteDisposition.WRITE_APPEND 
    )
    job_config = bigquery.LoadJobConfig(
        source_format=bigquery.SourceFormat.PARQUET,  
        write_disposition=disposition,  
        time_partitioning=bigquery.TimePartitioning(field="event_date"),
    )
    with open(path, "rb") as f: 
        job = client.load_table_from_file(f, TABLE, job_config=job_config)  
    job.result()
    print(f"loaded {i + 1}/{len(files)}: {path}")