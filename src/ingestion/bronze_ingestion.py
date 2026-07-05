from src.utils.spark_session import create_spark_session
from src.utils.config import RAW_DATA_PATH, BRONZE_DATA_PATH


BRONZE_TABLES = {
    "olist_customers_dataset.csv": "bronze_customers",
    "olist_geolocation_dataset.csv": "bronze_geolocation",
    "olist_order_items_dataset.csv": "bronze_order_items",
    "olist_order_payments_dataset.csv": "bronze_payments",
    "olist_order_reviews_dataset.csv": "bronze_reviews",
    "olist_orders_dataset.csv": "bronze_orders",
    "olist_products_dataset.csv": "bronze_products",
    "olist_sellers_dataset.csv": "bronze_sellers",
    "product_category_name_translation.csv": "bronze_category_translation",
}


def read_csv(spark, file_name):
    file_path = RAW_DATA_PATH / file_name

    df = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(str(file_path))
    )

    return df


def write_bronze_parquet(df, table_name):
    output_path = BRONZE_DATA_PATH / table_name

    (
        df.write
        .mode("overwrite")
        .parquet(str(output_path))
    )


def main():
    spark = create_spark_session()

    for file_name, table_name in BRONZE_TABLES.items():
        print("=" * 80)
        print(f"Processing file: {file_name}")
        print(f"Target bronze table: {table_name}")
        print("=" * 80)

        df = read_csv(spark, file_name)

        print("\nSchema:")
        df.printSchema()

        total_records = df.count()
        duplicate_records = total_records - df.dropDuplicates().count()

        print(f"\nTotal Records: {total_records}")
        print(f"Duplicate Records: {duplicate_records}")

        write_bronze_parquet(df, table_name)

        print(f"\nBronze table created successfully: {table_name}\n")

    spark.stop()

    print("All Bronze tables created successfully!")


if __name__ == "__main__":
    main()