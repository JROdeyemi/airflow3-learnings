from airflow.sdk import dag, task, asset
from pendulum import datetime
import os 
from asset_13 import fetch_data


@asset(
        schedule=fetch_data,
        # This is where the data will be stored. Optional.
        uri="/opt/airflow/logs/data/data_processed.txt",
        name="process_data"
)
def process_data(self):

    # Ensure the directory exists before writing the file
    os.makedirs(os.path.dirname(self.uri), exist_ok=True)

    # Simulate data processing and write to the specified URI
    with open(self.uri, "w") as f:
        f.write("Data Processed successfully")

    print(f"Data has been processed and stored at {self.uri}!")