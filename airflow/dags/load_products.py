
from airflow.sdk import dag, task
from airflow.exceptions import AirflowException
import os
import json
from dotenv import load_dotenv
load_dotenv()
from pprint import pprint
from datetime import timedelta
import pandas as pd


from include.api import schema, api_fn
from include.dq import data_quality
from include.pgdb import tables, crud
from include.pgdb.connection import engine, metadata




API_URL = os.getenv("API_URL")
API_HEADERS = json.loads( str(os.getenv("API_HEADERS")) )




@dag(
    schedule=None,
    tags=["raw", "products"]
)
def load_products():

    @task(
        retries=3,
        retry_delay=timedelta(seconds=30),
        retry_exponential_backoff=True,
    )
    def get_api_products():
        url = f"{API_URL}/airflow_pj/product_list"

        data = api_fn.get_api_data(url, API_HEADERS)

        pprint(data)
        return data


    @task
    def create_table_if_not_exists():

        crud.check_connection()
        crud.drop_table_if_exists("products")
        crud.create_table_if_not_exists()


    @task
    def load_to_pgdb(data):

        crud.table_bulk_insert("products", data)


    @task
    def validate_api():

        rows = crud.table_select_all("products")
        pprint(rows)

        result = api_fn.validate_api_data( schema.Product, rows)
        pprint(result)
        return result


    @task
    def product_id_check_unique(data):

        result = data_quality.is_column_unique("product_id", data["valid_list"])
        if result == False:
            raise AirflowException("Product_id column is not unique.")


    @task
    def save_as_parquet(data):
        df = pd.DataFrame(data["valid_list"])

        OUTPUT_PATH = "/tmp"
        FILE_PATH = f"{OUTPUT_PATH}/products.parquet"
        df.to_parquet(FILE_PATH, engine="pyarrow")


    @task
    def upload_gcs():
        pass


    @task
    def upload_bq():
        pass


    create_table = create_table_if_not_exists()
    api_data = get_api_products()
    upload_pg = load_to_pgdb(api_data)
    velidated_data = validate_api()
    check_unique = product_id_check_unique(velidated_data)
    to_parquet = save_as_parquet(velidated_data)

    [create_table , api_data] >> upload_pg >> velidated_data >> check_unique >> to_parquet


load_products()
