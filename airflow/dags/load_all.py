from airflow.sdk import dag, task
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator


@dag(
    schedule=None
)
def load_all():

    @task
    def start():
        print("start")

    trigger_b = TriggerDagRunOperator(
        task_id="trigger_dag_load_product",
        trigger_dag_id="load_product",
        wait_for_completion=True,
        poke_interval=30,
    )

    trigger_c = TriggerDagRunOperator(
        task_id="trigger_dag_load_customers",
        trigger_dag_id="load_customers",
        wait_for_completion=True,
        poke_interval=30,
    )

    trigger_d = TriggerDagRunOperator(
        task_id="trigger_dag_load_orders",
        trigger_dag_id="dag_load_orders",
        wait_for_completion=True,
        poke_interval=30,
    )

    start() >> trigger_b >> trigger_c >> trigger_d


load_all()