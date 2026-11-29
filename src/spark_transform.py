
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

RAW_PATH = "data/raw/subway_ridership.json"
OUTPUT_PATH = "data/processed/spark_ridership"


def create_spark_session():
    spark = (
        SparkSession.builder
        .appName("NYC Transit Spark ETL")
        .master("local[2]")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    return spark


def read_data(spark):
    return spark.read.json(
        RAW_PATH,
        multiLine=True
    )


def transform_data(df):
    columns_to_keep = [
        "transit_timestamp",
        "transit_mode",
        "station_complex_id",
        "station_complex",
        "borough",
        "payment_method",
        "fare_class_category",
        "ridership",
        "transfers",
        "latitude",
        "longitude"
    ]

    df = df.select(*columns_to_keep)

    # Convert column data types
    df = (
        df.withColumn(
            "transit_timestamp",
            F.try_to_timestamp("transit_timestamp")
        )
        .withColumn(
            "ridership",
            F.col("ridership").try_cast("double")
        )
        .withColumn(
            "transfers",
            F.col("transfers").try_cast("double")
        )
        .withColumn(
            "station_complex_id",
            F.col("station_complex_id").try_cast("long")
        )
        .withColumn(
            "latitude",
            F.col("latitude").try_cast("double")
        )
        .withColumn(
            "longitude",
            F.col("longitude").try_cast("double")
        )
    )

    # Remove duplicate records
    df = df.dropDuplicates()

    # Remove missing essential values
    df = df.dropna(
        subset=[
            "transit_timestamp",
            "ridership",
            "transfers"
        ]
    )

    # Filter invalid values
    df = df.filter(
        (F.col("ridership") >= 0) &
        (F.col("transfers") >= 0)
    )

    # Extract date and hour
    df = df.withColumn(
        "date",
        F.to_date("transit_timestamp")
    )

    df = df.withColumn(
        "hour",
        F.hour("transit_timestamp")
    )

    return df


def main():
    spark = create_spark_session()

    try:
        df = read_data(spark)

        original_count = df.count()

        cleaned_df = transform_data(df)

        cleaned_count = cleaned_df.count()

        print("\nData cleaning results:")
        print("Original records:", original_count)
        print("Cleaned records:", cleaned_count)
        print("Records removed:",
              original_count - cleaned_count)

        cleaned_df.printSchema()

        print("\nRidership by borough:")

        cleaned_df.groupBy("borough").agg(
            F.sum("ridership").alias("total_ridership")
        ).orderBy(
            F.col("total_ridership").desc()
        ).show()

        # Save transformed data
        cleaned_df.write.mode("overwrite").parquet(
            OUTPUT_PATH
        )

        print("Cleaned data saved to:", OUTPUT_PATH)

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
