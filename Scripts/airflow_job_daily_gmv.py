# TODO Imports
from airflow.decorators import dag
from airflow.datasets import Dataset
from airflow.utils.dates import days_ago
from airflow.operators.empty import EmptyOperator
from airflow.providers.amazon.aws.operators.emr import EmrServerlessStartJobOperator

# TODO Datasets

# TODO Connections & Variables
REGION = "us-east-2"
AWS_BUCKET = "s3://jonf-bucket"
APPLICATION_ID = "00g2o9ghvm3c820d"
EXECUTION_ROLE_ARN = "arn:aws:iam::819894335118:role/emr-serverless-execution-role"

# TODO Default Arguments
default_args = {
    "owner": "João Pedro",
    "retries": 1
}

# TODO DAG Definition
@dag(
    dag_id='daily_gmv',
    start_date=days_ago(1),
    schedule="0 * * * *",
    max_active_runs=1,
    catchup=False,
    tags=['aws', 'emr', 'transform'],
    default_args=default_args
)
def init():

    # TODO Tasks
    start = EmptyOperator(task_id="start")
    end = EmptyOperator(task_id="end")

    run_emr_serverless_job = EmrServerlessStartJobOperator(
        task_id="run_emr_serverless_job",
        application_id=APPLICATION_ID,
        execution_role_arn=EXECUTION_ROLE_ARN,
        job_driver={
            "sparkSubmit": {
                "entryPoint":f"{AWS_BUCKET}/jobs/gmv-daily.py",
                "entryPointArguments": ["--snapshot-date", "{{ macros.ds_add(ds, -1) }}"],
                "sparkSubmitParameters": (
                    "--conf spark.executor.memory=4g "
                    "--conf spark.executor.cores=2 "
                    "--conf spark.driver.memory=2g "
                    "--conf spark.jars=/usr/share/aws/delta/lib/delta-spark.jar,/usr/share/aws/delta/lib/delta-storage.jar "
                    "--conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension "
                    "--conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog "
                ),
            }
        },
        configuration_overrides={
            "monitoringConfiguration": {
                "s3MonitoringConfiguration": {"logUri": f"{AWS_BUCKET}/emr_serveless_logs/"}
            }
        },
        name="job-airflow-daily-gmv-{{ ds_nodash }}",
        wait_for_completion=True,
        aws_conn_id="aws_default"
    )

    # TODO Task Dependencies
    start >> run_emr_serverless_job >> end


# TODO DAG Instantiation
dag = init()