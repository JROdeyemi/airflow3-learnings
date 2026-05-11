from airflow.sdk import dag, task 

@dag(
        dag_id="parallel_dag",
)
def parallel_dag(): 

    @task.python
    def extract_task():
        print("Extracting data...")
        extracted_data_dict = {"api_extracted_data": [1, 2, 3],
                               "db_extracted_data": [4, 5, 6],
                               "s3_extracted_data": [7, 8, 9]}
        return extracted_data_dict


    @task.python
    def transform_task_api(data:dict):
        api_extracted_data = data["api_extracted_data"]
        print(f"Transforming API data: {api_extracted_data}...")
        transformed_api_data = [x * 10 for x in api_extracted_data]
        return transformed_api_data
    

    @task.python
    def transform_task_db(data:dict):
        db_extracted_data = data["db_extracted_data"]
        print(f"Transforming DB data: {db_extracted_data}...")
        transformed_db_data = [x * 100 for x in db_extracted_data]
        return transformed_db_data


    @task.python
    def transform_task_s3(data:dict):
        s3_extracted_data = data["s3_extracted_data"]
        print(f"Transforming S3 data: {s3_extracted_data}...")
        transformed_s3_data = [x * 1000 for x in s3_extracted_data]
        return transformed_s3_data

    @task.bash
    def load_task(api_data, db_data, s3_data):
        print("Loading data to destination...")
        # Use the transformed data here
        api_data = api_data
        db_data = db_data
        s3_data = s3_data

        return f"echo 'Loaded data: {api_data}, DB data: {db_data}, S3 data: {s3_data}'"


    # Define task dependencies
    extract = extract_task()
    transform_api = transform_task_api(extract)
    transform_db = transform_task_db(extract)
    transform_s3 = transform_task_s3(extract)
    load = load_task(transform_api, transform_db, transform_s3)

    extract >> [transform_api, transform_db, transform_s3] >> load


# Instantiate the DAG
parallel_dag()