from airflow.sdk import dag, task
from datetime import datetime

@dag(schedule='@daily', 
        start_date=datetime(2025, 1, 1),
        description='DAG to check data', tags=['data_engineering', 'astronomer'])
def check_dag():

    @task.bash
    def create_file():
        return 'echo "Hi there!" >/opt/airflow/logs/data/dummy'

    @task.bash
    def check_file_exists():
        return 'test -f /opt/airflow/logs/data/dummy'

    @task
    def read_file():
        print(open('/opt/airflow/logs/data/dummy', 'rb').read())

    create_file() >> check_file_exists() >> read_file()

check_dag()