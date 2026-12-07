import logging
from airflow.operators.bash import BashOperator

logger = logging.getLogger(__name__)

SODA_PATH = "/opt/airflow/include/soda"
DATASOURCE= "pg_datasource"

def data_quality(schema):
    try:
        task = BashOperator(
            task_id=f"data_quality_{schema}",
            bash_command=f"soda scan -d {DATASOURCE} -c {SODA_PATH}/configuration.yaml -v SCHEMA={schema} {SODA_PATH}/checks.yaml",
        )
        return task
    except Exception as e:
            logger.error(f"Error creating data quality task for schema: {schema}: {e}")
            raise e
