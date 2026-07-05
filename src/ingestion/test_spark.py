from src.utils.spark_session import create_spark_session

def main():

    spark = create_spark_session()

    print("=" * 50)
    print("RetailPulse Spark Session Started Successfully!")
    print("=" * 50)

    print("\nSpark Version:")
    print(spark.version)

    print("\nApplication Name:")
    print(spark.sparkContext.appName)

    spark.stop()

    print("\nSpark Session Closed Successfully!")


if __name__ == "__main__":
    main()