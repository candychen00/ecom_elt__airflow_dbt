
from sqlalchemy import Table, text, select, delete
from sqlalchemy.exc import SQLAlchemyError

from airflow.exceptions import AirflowException

from include.pgdb.connection import engine, metadata
from include.pgdb import tables
from typing import Any





# --- TABLE OPERATION ---
def check_connection(engine = engine) -> bool:
    try:
        with engine.connect() as conn:
            conn.execute(text("SELECT 1"))
        print("Database connection OK")
        return True

    except SQLAlchemyError as e:
        raise AirflowException(f"Database connection failed: {e}") from e
    


    
def create_table_if_not_exists(engine= engine, meta_data= metadata):
    try:
        meta_data.create_all(engine, checkfirst=True)
        return True
    
    except Exception as e:
        raise AirflowException(f"Failed to create table: {e}") from e




def drop_table_if_exists(table_name: str, engine= engine):
    try:
        with engine.begin() as conn:
            conn.execute(
                text(f'DROP TABLE IF EXISTS "{table_name}"')
            )
        return True
    
    except Exception as e:
        raise AirflowException(f"Failed to drop table: {e}") from e






# --- CREATE ---

def table_bulk_insert(
        table_name: str, 
        data: list[dict], 
        engine = engine, 
        meta_data = metadata
    ):
    try:
        table_obj = Table(table_name, meta_data, autoload_with= engine)

        with engine.begin() as conn:
            stmt = table_obj.insert()
            conn.execute(stmt, data)
        return True
    
    except Exception as e:
        raise AirflowException(f"Failed to bulk insert data to table '{table_name}': {e}") from e
        



# --- READ ---

def table_select_all(table_name: str, engine = engine, meta_data = metadata):
    try:
        table_obj = Table(table_name, meta_data, autoload_with=engine)

        with engine.connect() as conn:
            stmt = table_obj.select()
            result = conn.execute(stmt).mappings()
        result_to_return = [ dict(row) for row in result ]
        return result_to_return

    except Exception as e:
        raise AirflowException(f"Failed to select all from '{table_name}': {e}") from e



def table_select_where_match(
        table_name: str, 
        where_column_is: str,
        where_value_is: Any,
        engine=engine, 
        meta_data= metadata,
    ):
    try:
        table_obj = Table(table_name, meta_data, autoload_with=engine)

        with engine.connect() as conn:
            stmt = table_obj.select().where( table_obj.columns[where_column_is] == where_value_is )
            result = conn.execute(stmt).mappings()

        result_to_return = [ dict(row) for row in result]
        return result_to_return

    except Exception as e:
        raise AirflowException(f"Failed to select certain match data from '{table_name}': {e}") from e



def table_select_custom_sql( sql: str, engine= engine ):
    try:
        with engine.connect() as conn:
            result = conn.execute(text(sql)).mappings()

        result_to_return = [ dict(row) for row in result]
        return result_to_return

    except Exception as e:
        raise AirflowException(f"Failed to run custom sql: {e}") from e



def select_single_col_values(
        table_name: str, 
        column_name: str, 
        engine = engine, 
        meta_data = metadata
    ) -> list[Any]:
    try:
        table_obj = Table(table_name, meta_data, autoload_with=engine)

        if column_name not in table_obj.c:
            raise AirflowException(f"Column '{column_name}' does not exist")

        stmt = select(table_obj.c[column_name])

        with engine.connect() as conn:
            result = conn.execute(stmt)
            result_to_return = result.scalars().all()
        print(result_to_return)
        return result_to_return

    except Exception as e:
        raise AirflowException(f"Failed to retrive column '{column_name}' data from table '{table_name}': {e}") from e




# --- DELETE ---

def table_delete_all(table_name: str, engine=engine, meta_data = metadata):
    """Delete all rows from a table."""
    try:
        table_obj= Table(table_name, meta_data, autoload_with= engine)

        with engine.begin() as conn:
            stmt = delete(table_obj)
            conn.execute(stmt)
    except Exception as e:
        raise AirflowException(f"Failed to delete all from table '{table_name}'.") from e