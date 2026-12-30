
from airflow.sdk import dag, task, get_current_context
from airflow.providers.google.cloud.transfers.local_to_gcs import LocalFilesystemToGCSOperator
from airflow.providers.google.cloud.transfers.gcs_to_bigquery import GCSToBigQueryOperator
import os
import json
from dotenv import load_dotenv
load_dotenv()
from pprint import pprint
from datetime import timedelta
import pandas as pd
import uuid

from include.api import api_fn, schema
from include.pgdb import crud







NUM_CUSTOMERS_TO_LOAD = os.getenv("NUM_CUSTOMERS_TO_LOAD", 10)

API_URL_BASE = os.getenv("API_URL_BASE")
API_URL_HEADERS = json.loads( str(os.getenv("API_URL_HEADERS")) )

PARQUET_OUTPUT_PATH = "/tmp/customers.parquet"

FILE_PREFIX = os.getenv( "FILE_PREFIX", "prod")
GCS_BUCKET_NAME = "faker-ecom-pipeline"
BQ_DATASET_NAME = os.getenv( "BQ_DATASET_NAME", "ecom_elt__PROD__airflow_raw")







@dag(
    schedule=None,
    tags= ["airflow_elt", "raw", "customers"]
)
def load_customers():


    @task(
        retries=3,
        retry_delay=timedelta(seconds=20),
        multiple_outputs=True 
    )
    def get_api_customers() -> dict[str, list[dict] | str]:

        ctx = get_current_context()
        run_time = ctx["logical_date"].in_timezone("Asia/Taipei").strftime("%Y-%m-%d %H:%M:%S")
        print(f"run_time = {run_time}")

        num = NUM_CUSTOMERS_TO_LOAD
        url = f"{API_URL_BASE}/airflow_pj/fake_customers?num={num}"
        result = api_fn.get_api_data(url, API_URL_HEADERS)

        df = pd.DataFrame(result)
        batch_id = str(uuid.uuid4())
        df["batch_id"] = batch_id
        df["created_at"] = run_time
        df["updated_at"] = run_time
        

        result_to_return = df.to_dict(orient="records")
        pprint(result_to_return)
        return {
            "api_data": result_to_return,
            "batch_id": batch_id
        }



    @task
    def validate_api(payload: dict[str, list[dict] | str]):

        result = api_fn.validate_api_data(schema.Customer, payload["api_data"])
        pprint(result)
        return result



    @task
    def save_to_pgdb(payload: api_fn.ApiValidationResult):

        crud.create_table_if_not_exists()
        crud.table_delete_all("customers")
        crud.table_bulk_insert("customers", payload["valid_list"])



    @task
    def fetch_batch_data() -> list[dict]:

        ctx = get_current_context()
        batch_id = ctx["ti"].xcom_pull( task_ids= "get_api_customers", key="batch_id" )

        result = crud.table_select_where_match(
            table_name= "customers", 
            where_column_is= "batch_id", 
            where_value_is= batch_id
        )
        pprint(result)
        return result



    @task
    def save_as_parquet(records: list[dict]):

        df = pd.DataFrame(records)
        df.to_parquet(PARQUET_OUTPUT_PATH, engine="pyarrow")
        


    GCS_CUST_FILE_PATH = (
        f"{FILE_PREFIX}"
        "/customers"
        "/date={{ logical_date.in_timezone('Asia/Taipei').strftime('%Y-%m-%d') }}"
        "/batch_id={{ ti.xcom_pull(task_ids='get_api_customers', key='batch_id') }}"
            "_{{ logical_date.in_timezone('Asia/Taipei').strftime('%Y-%m-%dT%H%M%S') }}.parquet"
    )


    upload_gcs = LocalFilesystemToGCSOperator(
        task_id= "upload_gcs",
        gcp_conn_id='google_cloud_default',
        # local
        src= PARQUET_OUTPUT_PATH,
        # gcs
        bucket= GCS_BUCKET_NAME,
        dst= GCS_CUST_FILE_PATH,
    )



    upload_bq = GCSToBigQueryOperator(
        task_id= "upload_bq",
        gcp_conn_id='google_cloud_default',
        # gcs
        bucket= GCS_BUCKET_NAME,
        source_objects= GCS_CUST_FILE_PATH,
        source_format= "PARQUET",
        # bq
        destination_project_dataset_table= f"{BQ_DATASET_NAME}.raw_customers",
        create_disposition='CREATE_IF_NEEDED',
        write_disposition='WRITE_APPEND',
    )

        


    api_data = get_api_customers()
    validate = validate_api(api_data)
    to_pg = save_to_pgdb(validate)
    batch = fetch_batch_data()
    to_parquet = save_as_parquet(batch)
    to_gcs = upload_gcs
    to_bq = upload_bq

    api_data >> validate >> to_pg >> batch >> to_parquet >> to_gcs >> to_bq


load_customers()