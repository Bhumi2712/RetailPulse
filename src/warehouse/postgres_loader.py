from sqlalchemy import create_engine
from src.utils.config import (
    DB_HOST,
    DB_PORT,
    DB_NAME,
    DB_USER,
    DB_PASSWORD,
    GOLD_DATA_PATH,
)

import pandas as pd
from pathlib import Path


engine = create_engine(
    f"postgresql+psycopg2://{DB_USER}:{DB_PASSWORD}@{DB_HOST}:{DB_PORT}/{DB_NAME}"
)


gold_tables = [
    "dim_customers",
    "dim_sellers",
    "dim_products",
    "dim_date",
    "fact_orders",
    "fact_order_items",
]


for table in gold_tables:

    print("=" * 70)
    print(f"Loading {table}")

    folder = GOLD_DATA_PATH / table

    parquet_files = list(Path(folder).glob("*.parquet"))

    if len(parquet_files) == 0:
        print("No parquet file found.")
        continue

    df = pd.read_parquet(parquet_files[0])

    print(df.head())

    df.to_sql(
        table,
        engine,
        if_exists="replace",
        index=False,
    )

    print(f"{table} loaded successfully.")