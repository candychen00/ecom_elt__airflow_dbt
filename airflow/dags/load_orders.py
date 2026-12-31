
"""
fetch rand customers, generate x rand orders for that cust after its join date
"""


from airflow.sdk import dag, task, task_group, get_current_context
from airflow.providers.google.cloud.hooks.bigquery import BigQueryHook
from airflow.providers.google.cloud.transfers.local_to_gcs import LocalFilesystemToGCSOperator
from airflow.providers.google.cloud.transfers.gcs_to_bigquery import GCSToBigQueryOperator
from pprint import pprint
import random
from faker import Faker
from datetime import date
import pandas as pd
import os
from dotenv import load_dotenv
load_dotenv()

from include.pgdb import crud






NUM_ORDER_ITERATIONS = int( os.getenv("NUM_ORDER_ITERATIONS", 30) )

fake = Faker("en_US")

LOCAL_PARQUET_FILE_PATH = "/tmp/orders.parquet"

bq_hook = BigQueryHook(
    gcp_conn_id="google_cloud_default",
    use_legacy_sql= False,
    location= "us-east1"
)

FILE_PREFIX = os.getenv( "FILE_PREFIX", "prod")
BQ_DATASET_NAME = os.getenv( "BQ_DATASET_NAME", "ecom_elt__PROD__airflow_raw")






@dag(
    schedule= None,
    tags= ["airflow_elt", "raw", "orders"]
)
def load_orders():

    @task
    def set_iterations() -> list[int]:
        return list(range(NUM_ORDER_ITERATIONS))


    @task
    def get_batch_id() -> str:
        return str(fake.uuid4())


    @task
    def get_all_prod_ids() -> list[int]:

        result= crud.select_single_col_values("products", "product_id")
        return result 


    @task
    def setup_orders_table():
        
        crud.create_table_if_not_exists()
        crud.table_delete_all("orders")


    @task_group
    def generate_orders_for_customer(iter_list: int):

        @task
        def get_customer() -> dict:

            sql= f"""
            SELECT *
            FROM `{BQ_DATASET_NAME}.raw_customers`
            ORDER BY RAND()
            LIMIT 1;
            """
            result = bq_hook.get_df(sql).to_dict(orient="records")[0]
            pprint(result)
            return result
            
     
        @task
        def generate_orders(customer: dict) -> list[dict]:

            ctx = get_current_context()
            batch_id = ctx["ti"].xcom_pull(task_ids="get_batch_id")
            prod_ids = ctx["ti"].xcom_pull(task_ids="get_all_prod_ids")

            run_time = ctx["logical_date"].in_timezone("Asia/Taipei").strftime("%Y-%m-%d %H:%M:%S")

            orders = []
            rand_rows = random.randint(1,5)

            for _ in range(rand_rows):

                cust_signup_date = customer["signup_date"]

                order_at = fake.date_time_between(
                    start_date= date.fromisoformat(cust_signup_date), 
                    end_date= date(2026,6,30)
                ).strftime("%Y-%m-%d %H:%M:%S")

                orders.append({
                    "batch_id": batch_id,
                    "order_id": fake.uuid4(),
                    "customer_id": customer["customer_id"],
                    "product_id": random.choice(prod_ids),
                    "quantity": random.randint(1,20),
                    "ordered_at": order_at,
                    "created_at": run_time,
                    "updated_at": run_time,
                })
            
            pprint(orders)
            return orders


        @task
        def save_to_pgdb(orders_data: list[dict]):

            crud.table_bulk_insert("orders", orders_data)


        customer = get_customer()
        orders = generate_orders(customer)       #type:ignore
        to_pg = save_to_pgdb(orders)    #type:ignore

        customer >> orders >> to_pg


    @task
    def fetch_batch_data():

        ctx = get_current_context()
        batch_id = ctx["ti"].xcom_pull(task_ids="get_batch_id")

        result = crud.table_select_where_match("orders", "batch_id", batch_id)
        return result


    @task
    def save_to_parquet(records):

        df = pd.DataFrame(records)
        df.to_parquet(LOCAL_PARQUET_FILE_PATH)


    GCS_FILE_PATH = (
        f"{FILE_PREFIX}"
        "/orders"
        "/date={{ logical_date.in_timezone('Asia/Taipei').strftime('%Y-%m-%d') }}"
        "/orders_{{ ti.xcom_pull(task_ids='get_batch_id') }}.parquet"
    )


    upload_to_gcs = LocalFilesystemToGCSOperator(
        task_id = "upload_to_gcs",
        gcp_conn_id='google_cloud_default',
        # local
        src = LOCAL_PARQUET_FILE_PATH,
        # gcs
        bucket = "faker-ecom-pipeline",
        dst = GCS_FILE_PATH,
    )


    upload_to_bq = GCSToBigQueryOperator(
        task_id = "upload_to_bq",
        gcp_conn_id='google_cloud_default',
        # gcs
        bucket = "faker-ecom-pipeline",
        source_objects = GCS_FILE_PATH,
        source_format = "PARQUET",
        # bq
        destination_project_dataset_table = f"{BQ_DATASET_NAME}.raw_orders",
        create_disposition='CREATE_IF_NEEDED',
        write_disposition='WRITE_APPEND',
    )



    iterations = set_iterations()
    bid = get_batch_id()
    pids = get_all_prod_ids()
    setup_table = setup_orders_table()
    repeat = generate_orders_for_customer.expand(iter_list= iterations)
    batch = fetch_batch_data()
    to_parquet = save_to_parquet(batch)
    to_gcs = upload_to_gcs
    to_bq = upload_to_bq

    [bid, pids, setup_table] >> repeat >> batch >> to_parquet >> to_gcs >> to_bq



load_orders()
