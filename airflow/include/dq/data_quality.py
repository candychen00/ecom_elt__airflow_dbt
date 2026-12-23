
import pandas as pd
from airflow.exceptions import AirflowException


def is_column_unique(column_name: str, data: list[dict]) -> bool:

    try:
        df = pd.DataFrame(data)

        if df[column_name].count() == df[column_name].nunique():
            print(f"Column '{column_name}' is unique.")
            return True
        else:
            print(f"Column '{column_name}' is NOT unique.")
            return False
    except Exception as e:
        raise AirflowException("Error checking column unique value.")
