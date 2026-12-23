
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
)