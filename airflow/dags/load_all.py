from airflow.sdk import dag, task
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator


@dag(
    schedule=None
)
def load_all():

    @task
    def start():
        print("start")

    prod = TriggerDagRunOperator(
        task_id="trigger_dag_load_products",
        trigger_dag_id="load_products",
        wait_for_completion=True,
        poke_interval=30,
    )

    cust = TriggerDagRunOperator(
        task_id="trigger_dag_load_customers",
        trigger_dag_id="load_customers",
        wait_for_completion=True,
        poke_interval=30,
    )

    ord = TriggerDagRunOperator(
        task_id="trigger_dag_load_orders",
        trigger_dag_id="load_orders",
        wait_for_completion=True,
        poke_interval=30,
    )

    start() >> prod >> cust >> ord


load_all()

