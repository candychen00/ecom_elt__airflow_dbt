
from sqlalchemy import (
    Table, Column,
    Integer, String, Numeric, Float, Boolean, DateTime, Date
)
from include.pgdb.connection import metadata



products = Table(
    "products",
    metadata,
    Column( "product_id",  Integer, primary_key=True),
    Column( "fruit",  String, nullable=False),
    Column( "category",  String, nullable=False),
    Column( "price",  Numeric(10,2), nullable=False),
    Column( "created_at",  String, nullable=False),
)


customers = Table(
    "customers",
    metadata,
    Column("customer_id", String, primary_key=True),
    Column("name", String, nullable=False),
    Column("email", String, nullable=False),
    Column("state", String, nullable=False),
    Column("signup_date", String, nullable=False),
    Column("created_at", String, nullable=False),
    Column("updated_at", String, nullable=False),
    Column("batch_id", String, nullable=False),
)


orders = Table(
    "orders",
    metadata,
    Column("order_id", String, primary_key=True),
    Column("customer_id", String, nullable=False),
    Column("product_id", Integer, nullable=False),
    Column("quantity", Integer, nullable=False),
    Column("ordered_at", String, nullable=False),
    Column("created_at", String, nullable=False),
    Column("updated_at", String, nullable=False),
    Column("batch_id", String, nullable=False)
)