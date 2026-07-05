from pyspark.sql.functions import (
    col,
    to_date,
    year,
    month,
    dayofmonth,
    quarter,
    datediff,
    when,
    sum as spark_sum,
)

from src.utils.spark_session import create_spark_session
from src.utils.config import SILVER_DATA_PATH, GOLD_DATA_PATH


def read_silver(spark, table_name):
    input_path = SILVER_DATA_PATH / f"silver_{table_name}"
    return spark.read.parquet(str(input_path))


def write_gold(df, table_name):
    output_path = GOLD_DATA_PATH / table_name

    (
        df.write
        .mode("overwrite")
        .parquet(str(output_path))
    )


def create_dim_customers(customers_df):
    return customers_df.select(
        "customer_id",
        "customer_unique_id",
        "customer_zip_code_prefix",
        "customer_city",
        "customer_state",
    ).dropDuplicates(["customer_id"])


def create_dim_sellers(sellers_df):
    return sellers_df.select(
        "seller_id",
        "seller_zip_code_prefix",
        "seller_city",
        "seller_state",
    ).dropDuplicates(["seller_id"])


def create_dim_products(products_df, category_df):
    return (
        products_df
        .join(category_df, on="product_category_name", how="left")
        .select(
            "product_id",
            "product_category_name",
            "product_category_name_english",
            "product_name_length",
            "product_description_length",
            "product_photos_qty",
            "product_weight_g",
            "product_length_cm",
            "product_height_cm",
            "product_width_cm",
        )
        .dropDuplicates(["product_id"])
    )


def create_dim_date(orders_df):
    dates_df = orders_df.select(
        to_date(col("order_purchase_timestamp")).alias("date")
    ).dropna().dropDuplicates(["date"])

    return dates_df.select(
        col("date").alias("date_id"),
        year(col("date")).alias("year"),
        month(col("date")).alias("month"),
        quarter(col("date")).alias("quarter"),
        dayofmonth(col("date")).alias("day"),
    )


def create_fact_orders(orders_df):
    return orders_df.select(
        "order_id",
        "customer_id",
        "order_status",
        to_date(col("order_purchase_timestamp")).alias("order_purchase_date"),
        "order_purchase_timestamp",
        "order_approved_at",
        "order_delivered_carrier_date",
        "order_delivered_customer_date",
        "order_estimated_delivery_date",
        datediff(
            col("order_delivered_customer_date"),
            col("order_purchase_timestamp"),
        ).alias("delivery_time_days"),
        datediff(
            col("order_delivered_customer_date"),
            col("order_estimated_delivery_date"),
        ).alias("delivery_delay_days"),
        when(
            col("order_delivered_customer_date") <= col("order_estimated_delivery_date"),
            "on_time_or_early",
        ).otherwise("late").alias("delivery_status"),
    ).dropDuplicates(["order_id"])


def create_fact_order_items(order_items_df):
    return order_items_df.select(
        "order_id",
        "order_item_id",
        "product_id",
        "seller_id",
        "shipping_limit_date",
        "price",
        "freight_value",
        (col("price") + col("freight_value")).alias("total_item_value"),
    ).dropDuplicates(["order_id", "order_item_id"])
def main():
    spark = create_spark_session()

    print("=" * 80)
    print("Loading Silver Tables...")
    print("=" * 80)

    customers = read_silver(spark, "customers")
    sellers = read_silver(spark, "sellers")
    products = read_silver(spark, "products")
    category = read_silver(spark, "category_translation")
    orders = read_silver(spark, "orders")
    order_items = read_silver(spark, "order_items")

    print("Creating Dimension Tables...")

    dim_customers = create_dim_customers(customers)
    write_gold(dim_customers, "dim_customers")
    print("✓ dim_customers created")

    dim_sellers = create_dim_sellers(sellers)
    write_gold(dim_sellers, "dim_sellers")
    print("✓ dim_sellers created")

    dim_products = create_dim_products(products, category)
    write_gold(dim_products, "dim_products")
    print("✓ dim_products created")

    dim_date = create_dim_date(orders)
    write_gold(dim_date, "dim_date")
    print("✓ dim_date created")

    print("\nCreating Fact Tables...")

    fact_orders = create_fact_orders(orders)
    write_gold(fact_orders, "fact_orders")
    print("✓ fact_orders created")

    fact_order_items = create_fact_order_items(order_items)
    write_gold(fact_order_items, "fact_order_items")
    print("✓ fact_order_items created")

    print("\n" + "=" * 80)
    print("🎉 GOLD LAYER CREATED SUCCESSFULLY!")
    print("=" * 80)

    spark.stop()


if __name__ == "__main__":
    main()