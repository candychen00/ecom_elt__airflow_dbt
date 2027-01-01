
from airflow.sdk import dag, task
from airflow.exceptions import AirflowException
from airflow.providers.google.cloud.transfers.local_to_gcs import LocalFilesystemToGCSOperator
from airflow.providers.google.cloud.transfers.gcs_to_bigquery import GCSToBigQueryOperator
import os
import json
from dotenv import load_dotenv
load_dotenv()
from pprint import pprint
from datetime import timedelta, datetime
from zoneinfo import ZoneInfo
import pandas as pd

from include.api import schema, api_fn
from include.dq import data_quality
from include.pgdb import crud





API_URL_BASE = os.getenv("API_URL_BASE")
API_URL_HEADERS = json.loads( str(os.getenv("API_URL_HEADERS")) )

PARQUET_OUTPUT_PATH = "/tmp/products.parquet"

GCS_BUCKET_NAME = "faker-ecom-pipeline"
FILE_PREFIX = os.getenv( "FILE_PREFIX", "prod")
GCS_PRODUCT_FILE_PATH = f"{FILE_PREFIX}/products/products.parquet"
BQ_DATASET_NAME = os.getenv( "BQ_DATASET_NAME", "ecom_elt__PROD__airflow_raw")




@dag(
    schedule=None,
    tags=["airflow_elt", "raw", "products"]
)
def load_products():


    @task(
        retries=3,
        retry_delay=timedelta(seconds=30),
        retry_exponential_backoff=True,
    )
    def get_api_products() -> list[dict]:

        url = f"{API_URL_BASE}/airflow_pj/product_list"
        data = api_fn.get_api_data(url, API_URL_HEADERS)

        df = pd.DataFrame(data)
        df["created_at"] = datetime.now(ZoneInfo("Asia/Taipei")).strftime("%Y-%m-%dT%H:%M:%S")
        data_to_return = df.to_dict(orient="records")

        pprint(data_to_return)
        return data_to_return



    @task
    def create_table_if_not_exists():

        crud.check_connection()
        crud.drop_table_if_exists("products")
        crud.create_table_if_not_exists()



    @task
    def load_to_pgdb(data: list[dict]):

        crud.table_bulk_insert("products", data)



    @task
    def validate_api() -> api_fn.ApiValidationResult:

        rows = crud.table_select_all("products")
        pprint(rows)

        result = api_fn.validate_api_data( schema.Product, rows)
        pprint(result)
        return result



    @task
    def product_id_check_unique(data: api_fn.ApiValidationResult):

        result = data_quality.is_column_unique("product_id", data["valid_list"])
        if result == False:
            raise AirflowException("Product_id column is not unique.")



    @task
    def save_as_parquet(data: api_fn.ApiValidationResult):

        df = pd.DataFrame(data["valid_list"])
        df.to_parquet(PARQUET_OUTPUT_PATH, engine="pyarrow")



    upload_gcs = LocalFilesystemToGCSOperator(
        task_id = "upload_gcs",
        # local
        src= PARQUET_OUTPUT_PATH,
        # gcs
        gcp_conn_id= 'google_cloud_default',
        bucket= GCS_BUCKET_NAME,
        dst= GCS_PRODUCT_FILE_PATH,
    )



    upload_bq = GCSToBigQueryOperator(
        task_id= "upload_bq",
        gcp_conn_id= 'google_cloud_default',
        # gcs
        bucket= GCS_BUCKET_NAME,
        source_objects= GCS_PRODUCT_FILE_PATH,
        source_format= "PARQUET",
        # bq
        destination_project_dataset_table= f"{BQ_DATASET_NAME}.raw_products",
        write_disposition="WRITE_TRUNCATE",
        create_disposition="CREATE_IF_NEEDED",
    )



    @task.bash
    def dbt_run():
        return '''
        cd /opt/airflow/dbt && 
        dbt run --select "tag:products"
        '''



    @task.bash
    def dbt_test():
        return '''
        cd /opt/airflow/dbt && 
        dbt test --select "tag:products"
        '''



    create_table = create_table_if_not_exists()
    api_data = get_api_products()
    upload_pg = load_to_pgdb(api_data)
    velidated_data = validate_api()
    check_unique = product_id_check_unique(velidated_data)
    to_parquet = save_as_parquet(velidated_data)
    to_gcs = upload_gcs
    to_bq = upload_bq
    dbt_run = dbt_run()
    dbt_test = dbt_test()

    [create_table , api_data] >> upload_pg >> velidated_data >> check_unique >> to_parquet >> to_gcs >> to_bq >> dbt_run >> dbt_test

load_products()
