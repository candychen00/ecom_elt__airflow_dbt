
from sqlalchemy import MetaData, create_engine
import os
from dotenv import load_dotenv
load_dotenv()



DB_USER = os.getenv("ECOM_DB_USER", "ecom")
DB_PASSWORD = os.getenv("ECOM_DB_PASSWORD", "ecom")
DB_HOST = os.getenv("ECOM_DB_HOST", "postgres-db")
DB_PORT = os.getenv("ECOM_DB_PORT", "5432")
DB_NAME = os.getenv("ECOM_DB_NAME", "ecom")



engine = create_engine(
    f"postgresql+psycopg://{DB_USER}:{DB_PASSWORD}@{DB_HOST}:{DB_PORT}/{DB_NAME}"
)
metadata = MetaData()


