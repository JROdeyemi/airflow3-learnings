from airflow.sdk import dag, task 
from pendulum import datetime, duration
from airflow.timetables.trigger import DeltaTriggerTimetable

@dag(
        dag_id="delta_schedule_dag",
        start_date=datetime(year=2026, month=5, day=1, tz="GMT"),
        schedule=DeltaTriggerTimetable(duration(days=3)),
        end_date=datetime(year=2026, month=5, day=15, tz="GMT"),
        is_paused_upon_creation=False, 
        catchup=False
)
def delta_schedule_dag(): 

    @task.python
    def first_task():
        print("This is the first task")


    @task.python
    def second_task():
        print("This is the second task")


    @task.python
    def third_task():
        print("This is the third task. DAG is complete!")


    # Define task dependencies
    first = first_task()
    second = second_task()
    third = third_task()

    first >> second >> third


# Instantiate the DAG
delta_schedule_dag()