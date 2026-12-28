"""Integration tests for crud.py: real engine, separate test table."""

import pytest
from airflow.exceptions import AirflowException
from sqlalchemy import Column, Integer, MetaData, String, Table
from sqlalchemy.exc import ProgrammingError

from include.pgdb import crud
from include.pgdb.connection import engine


TABLE = "test_crud_table"

# Separate metadata, so the test table is never added to the project's tables
test_metadata = MetaData()
test_table = Table(
    TABLE,
    test_metadata,
    Column("id", Integer, primary_key=True),
    Column("fruit", String, nullable=False),
)

ROWS = [
    {"id": 1, "fruit": "apple"},
    {"id": 2, "fruit": "banana"},
]


@pytest.fixture
def table():
    """Create an empty test table, and drop it after the test."""
    test_metadata.drop_all(engine)
    test_metadata.create_all(engine)
    yield
    test_metadata.drop_all(engine)


@pytest.fixture
def table_with_rows(table):
    with engine.begin() as conn:
        conn.execute(test_table.insert(), ROWS)


def select_all():
    with engine.connect() as conn:
        rows = conn.execute(test_table.select()).mappings().all()
    return [dict(row) for row in rows]


# --- TABLE OPERATION ---

def test_check_connection():
    assert crud.check_connection() is True


def test_create_table(table):
    test_metadata.drop_all(engine)

    crud.create_table_if_not_exists(meta_data=test_metadata)

    assert select_all() == []


def test_drop_table(table):
    test_metadata.drop_all(engine)

    with pytest.raises(ProgrammingError):  # table does not exist
        select_all()


# --- CREATE ---

def test_bulk_insert(table):
    crud.table_bulk_insert(TABLE, ROWS, meta_data=test_metadata)

    assert select_all() == ROWS


def test_bulk_insert_duplicate_id_saves_nothing(table):
    with pytest.raises(AirflowException):
        crud.table_bulk_insert(TABLE, [ROWS[0], ROWS[0]], meta_data=test_metadata)

    assert select_all() == []


# --- READ ---

def test_select_all(table_with_rows):
    result = crud.table_select_all(TABLE, meta_data=test_metadata)

    assert result == ROWS


def test_select_where_match(table_with_rows):
    result = crud.table_select_where_match(
        TABLE, "fruit", "apple", meta_data=test_metadata
    )

    assert result == [{"id": 1, "fruit": "apple"}]


def test_select_custom_sql(table_with_rows):
    result = crud.table_select_custom_sql(f"SELECT COUNT(*) AS total FROM {TABLE}")

    assert result == [{"total": 2}]


def test_select_single_col_values(table_with_rows):
    result = crud.select_single_col_values(TABLE, "fruit", meta_data=test_metadata)

    assert result == ["apple", "banana"]


def test_select_unknown_column_raises(table_with_rows):
    with pytest.raises(AirflowException):
        crud.select_single_col_values(TABLE, "no_such_column", meta_data=test_metadata)


# --- DELETE ---

def test_delete_all(table_with_rows):
    crud.table_delete_all(TABLE, meta_data=test_metadata)

    assert select_all() == []
