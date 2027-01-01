import os
import time
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.jobs import RunLifeCycleState, RunResultState
from dotenv import load_dotenv

# Load credentials locally (credentials/databricks.env) or inside Docker (/opt/airflow/credentials/databricks.env)
for env_path in (
    "/opt/airflow/credentials/databricks.env",
    os.path.join(os.path.dirname(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))), "credentials", "databricks.env"),
):
    if os.path.exists(env_path):
        load_dotenv(env_path)
        break

ws = WorkspaceClient(
    host=os.environ["DATABRICKS_HOST"],
    token=os.environ["DATABRICKS_TOKEN"],
)

job_trigger = ws.jobs.run_now(job_id=627854912798850)

while True:
    job_run = ws.jobs.get_run(job_trigger.run_id)

    # print(f"Job run status: {job_run.state.life_cycle_state}, result state: {job_run.state.result_state}")

    if job_run.state.life_cycle_state in [RunLifeCycleState.TERMINATED,RunLifeCycleState.SKIPPED,RunLifeCycleState.INTERNAL_ERROR]:
        if job_run.state.result_state == RunResultState.SUCCESS:
            print("Job completed successfully!")
            break
        else:
            raise Exception(f"Job failed with state: {job_run.state.result_state}")

    time.sleep(5)  # Wait for 5 seconds before checking the job status again

