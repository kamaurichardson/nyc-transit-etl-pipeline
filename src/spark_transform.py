
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder
    .appName("NYC Transit Spark Transformation")
    .master("local[2]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

# Read raw JSON data
df = spark.read.json(
    "data/raw/subway_ridership.json",
    multiLine=True
)

# Inspect dataset
print("\nDataset information:")
print("Total records:", df.count())
print("Total columns:", len(df.columns))

df.printSchema()
df.show(5)

# Select relevant columns
df = df.select(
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
)

# Convert ridership and transfers to numeric values
df = df.withColumn(
    "ridership",
    F.col("ridership").cast("double")
)

df = df.withColumn(
    "transfers",
    F.col("transfers").cast("double")
)

# Display Manhattan records
print("\nManhattan ridership:")
df.filter(
    F.col("borough") == "Manhattan"
).orderBy(
    F.col("ridership").desc()
).show(10)

# Aggregate ridership by borough
print("\nTotal ridership by borough:")

borough_summary = df.groupBy("borough").agg(
    F.sum("ridership").alias("total_ridership")
).orderBy(
    F.col("total_ridership").desc()
)

borough_summary.show()

spark.stop()
