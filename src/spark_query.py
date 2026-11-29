
from spark_transform import create_spark_session

spark = create_spark_session()

try:
    df = spark.read.parquet(
        "data/processed/spark_ridership"
    )

    print("Saved records:", df.count())
    print("Saved columns:", len(df.columns))

    df.printSchema()
    df.show(5)

    # Register a temporary SQL table
    df.createOrReplaceTempView("ridership")

    # Query the Spark DataFrame using SQL
    result = spark.sql("""
        SELECT
            borough,
            SUM(ridership) AS total_ridership
        FROM ridership
        GROUP BY borough
        ORDER BY total_ridership DESC
    """)

    result.show()

finally:
    spark.stop()
