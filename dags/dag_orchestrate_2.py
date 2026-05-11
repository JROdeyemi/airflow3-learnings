from airflow.sdk import dag, task 
import os

@dag(
        dag_id="second_orchestrator_dag",
)
def second_orchestrator_dag(): 

    @task.python
    def first_task():
        print("This is the first task")


    @task.python
    def second_task():
        print("This is the second task")


    @task.python
    def third_task():
        os.makedirs(os.path.dirname("/opt/airflow/logs/data"), exist_ok=True)

        # Simulate some processing and write to a file
        with open("/opt/airflow/logs/data/output_3.txt", "w") as f:
            f.write("This is the output of the third task. DAG is complete!")

        print("This is the third task. DAG is complete!")


    # Define task dependencies
    first = first_task()
    second = second_task()
    third = third_task()

    first >> second >> third


# Instantiate the DAG
second_orchestrator_dag()