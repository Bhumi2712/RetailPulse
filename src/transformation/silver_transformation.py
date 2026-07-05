from pyspark.sql.functions import col, trim, lower, to_timestamp
from src.utils.spark_session import create_spark_session
from src.utils.config import BRONZE_DATA_PATH, SILVER_DATA_PATH


SILVER_TABLES = [
    "customers",
    "geolocation",
    "order_items",
    "payments",
    "reviews",
    "orders",
    "products",
    "sellers",
    "category_translation",
]


def read_bronze(spark, table_name):
    input_path = BRONZE_DATA_PATH / f"bronze_{table_name}"
    return spark.read.parquet(str(input_path))


def write_silver(df, table_name):
    output_path = SILVER_DATA_PATH / f"silver_{table_name}"

    (
        df.write
        .mode("overwrite")
        .parquet(str(output_path))
    )


def clean_string_columns(df):
    for column_name, dtype in df.dtypes:
        if dtype == "string":
            df = df.withColumn(column_name, lower(trim(col(column_name))))
    return df


def clean_customers(df):
    df = df.dropDuplicates(["customer_id"])
    df = clean_string_columns(df)
    return df


def clean_geolocation(df):
    df = df.dropDuplicates()
    df = clean_string_columns(df)
    return df


def clean_order_items(df):
    df = df.dropDuplicates(["order_id", "order_item_id"])
    return df


def clean_payments(df):
    df = df.dropDuplicates(["order_id", "payment_sequential"])
    df = clean_string_columns(df)
    return df


def clean_reviews(df):
    df = df.dropDuplicates(["review_id"])
    df = clean_string_columns(df)

    df = df.withColumn(
        "review_creation_date",
        to_timestamp(col("review_creation_date"))
    )

    df = df.withColumn(
        "review_answer_timestamp",
        to_timestamp(col("review_answer_timestamp"))
    )

    return df


def clean_orders(df):
    df = df.dropDuplicates(["order_id"])
    df = clean_string_columns(df)

    date_columns = [
        "order_purchase_timestamp",
        "order_approved_at",
        "order_delivered_carrier_date",
        "order_delivered_customer_date",
        "order_estimated_delivery_date",
    ]

    for date_col in date_columns:
        df = df.withColumn(date_col, to_timestamp(col(date_col)))

    return df


def clean_products(df):
    df = df.dropDuplicates(["product_id"])
    df = clean_string_columns(df)

    df = df.withColumnRenamed("product_name_lenght", "product_name_length")
    df = df.withColumnRenamed("product_description_lenght", "product_description_length")

    return df


def clean_sellers(df):
    df = df.dropDuplicates(["seller_id"])
    df = clean_string_columns(df)
    return df


def clean_category_translation(df):
    df = df.dropDuplicates(["product_category_name"])
    df = clean_string_columns(df)
    return df


def apply_cleaning(df, table_name):
    if table_name == "customers":
        return clean_customers(df)

    if table_name == "geolocation":
        return clean_geolocation(df)

    if table_name == "order_items":
        return clean_order_items(df)

    if table_name == "payments":
        return clean_payments(df)

    if table_name == "reviews":
        return clean_reviews(df)

    if table_name == "orders":
        return clean_orders(df)

    if table_name == "products":
        return clean_products(df)

    if table_name == "sellers":
        return clean_sellers(df)

    if table_name == "category_translation":
        return clean_category_translation(df)

    return df


def main():
    spark = create_spark_session()

    for table_name in SILVER_TABLES:
        print("=" * 80)
        print(f"Processing Silver table: silver_{table_name}")
        print("=" * 80)

        df = read_bronze(spark, table_name)

        before_count = df.count()

        cleaned_df = apply_cleaning(df, table_name)

        after_count = cleaned_df.count()

        print(f"Records before cleaning: {before_count}")
        print(f"Records after cleaning: {after_count}")

        print("\nSchema after cleaning:")
        cleaned_df.printSchema()

        write_silver(cleaned_df, table_name)

        print(f"Silver table created successfully: silver_{table_name}\n")

    spark.stop()
    print("All Silver tables created successfully!")


if __name__ == "__main__":
    main()