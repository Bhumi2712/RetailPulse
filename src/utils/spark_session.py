from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip

from .config import APP_NAME


def create_spark_session():

    builder = (
        SparkSession.builder
        .appName(APP_NAME)
        .master("local[*]")
        .config(
            "spark.sql.extensions",
            "io.delta.sql.DeltaSparkSessionExtension"
        )
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )
    )

    spark = configure_spark_with_delta_pip(builder).getOrCreate()

    return spark