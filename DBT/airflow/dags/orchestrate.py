from airflow.sdk import dag,task
from airflow.providers.standard.operators.bash import BashOperator



@dag
def orchestrate():

    @task
    def ingest_cdc():
        return "cdc data ingested"

    @task.bash
    def clean_target():
        return "rm -rf /opt/airflow/walmart_project/target && rm -rf /opt/airflow/walmart_project/logs"

    @task.bash
    def source_freshness():
        #Manually shared the working directory using 'cd' command before running
        return "cd /opt/airflow/walmart_project && dbt source freshness"

    silver_technical = BashOperator(
        task_id='silver_technical',
        bash_command='cd /opt/airflow/walmart_project && dbt run --select silver_technical' 
    )
   
    ingest_cdc() >> clean_target() >> source_freshness()

orchestrate_dag = orchestrate()
    

