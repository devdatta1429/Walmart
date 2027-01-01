from airflow.sdk import dag,task
from airflow.providers.standard.operators.bash import BashOperator
import pendulum

@dag(
    dag_id="orchestrate",
    schedule="0 11 * * *",
    catchup=False,
    start_date=pendulum.datetime(2027,1,1,tz="America/New_York")
)
def orchestrate():

    @task
    def ingest_cdc():
        return "python /opt/airflow/dags/test.py"

    @task.bash
    def clean_target():
        return "rm -rf /opt/airflow/walmart_project/target && rm -rf /opt/airflow/walmart_project/logs"

    @task.bash
    def source_freshness():
        #Manually shared the working directory using 'cd' command before running
        return "cd /opt/airflow/walmart_project && dbt source freshness"

    silver_technical = BashOperator(
        task_id='silver_technical',
        cwd='/opt/airflow/walmart_project',
        bash_command='dbt run --select silver_technical' 
    )

    silver_technical_tests = BashOperator(
        task_id='silver_technica_tests',
        cwd='/opt/airflow/walmart_project',
        bash_command='dbt test --select silver_technical' 
    )

    silver_business = BashOperator(
        task_id='silver_business',
        cwd='/opt/airflow/walmart_project',
        bash_command='dbt run --select silver_obt' 
    )

    silver_business_tests = BashOperator(
        task_id='silver_business_tests',
         cwd='/opt/airflow/walmart_project',
        bash_command='dbt test --select silver_obt' 
    )

    gold_ephemeral = BashOperator(
        task_id='gold_ephemeral',
        cwd='/opt/airflow/walmart_project',
        bash_command='dbt run --select gold/ephemeral' 
    )

    gold_dimensions = BashOperator(
        task_id='gold_dimensions',
        cwd='/opt/airflow/walmart_project',
        bash_command='dbt snapshot' 
        )

    gold_facts= BashOperator(
        task_id='gold_facts',
        cwd='/opt/airflow/walmart_project',
        bash_command='dbt run --select gold/fact' 
    )

    ingest_cdc() >> clean_target() >> source_freshness() >> silver_technical >> silver_technical_tests >> silver_business >> silver_business_tests >> gold_ephemeral >> gold_dimensions >> gold_facts

orchestrate_dag = orchestrate()
    

