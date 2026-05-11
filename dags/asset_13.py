from airflow.sdk import dag, task, asset
from pendulum import datetime
import os 


@asset(
        schedule="@daily",
        # This is where the data will be stored. Optional.
        uri="/opt/airflow/logs/data/data_extract.txt",
        name="fetch_data"
)
def fetch_data(self):

    # Ensure the directory exists before writing the file
    os.makedirs(os.path.dirname(self.uri), exist_ok=True)

    # Simulate data fetching and write to the specified URI
    with open(self.uri, "w") as f:
        f.write("Data Fetched successfully")

    print(f"Data has been fetched and stored at {self.uri}!")