from airflow.sdk import dag, task
from pendulum import datetime, duration
from airflow.timetables.events import EventsTimetable 

special_dates = EventsTimetable(event_dates=[
    datetime(2026,5,1),
    datetime(2026,5,15),
    datetime(2026,5,26),
    datetime(2026,5,30)
])

@dag(
        dag_id="special_dates_dag",
        schedule=special_dates,
        start_date=datetime(year=2026, month=5, day=1, tz="GMT"),
        end_date=datetime(year=2026, month=5, day=31, tz="GMT"),
        catchup=False
)

def special_dates_dag():

    @task.python
    def special_event_task(**kwargs):
        execution_date = kwargs["logical_date"]
        print(f"Running task for special event on {execution_date}!")


    # Define task dependencies
    special_event = special_event_task()

# Instantiate the DAG
special_dates_dag()