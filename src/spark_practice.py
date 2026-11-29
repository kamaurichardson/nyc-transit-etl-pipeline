
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder
    .appName("NYC Transit ETL")
    .master("local[2]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

data = [
    ("Manhattan", 150),
    ("Brooklyn", 80),
    ("Queens", 120),
    ("Bronx", 60),
    ("Brooklyn", 200)
]

columns = ["borough", "ridership"]

df = spark.createDataFrame(data, columns)

# Inspect the DataFrame
print("\nOriginal DataFrame:")
df.show()

print("Total records:", df.count())
print("Column names:", df.columns)
df.printSchema()

# Select specific columns
print("\nSelected columns:")
df.select("borough").show()

# Filter records
print("\nBrooklyn records:")
df.filter(F.col("borough") == "Brooklyn").show()

# Sort records
print("\nSorted ridership:")
df.orderBy(F.col("ridership").desc()).show()

# Create a calculated column
print("\nAdjusted ridership:")
df.withColumn(
    "adjusted_ridership",
    F.col("ridership") * 1.10
).show()

# Aggregate records
print("\nTotal ridership by borough:")
df.groupBy("borough").agg(
    F.sum("ridership").alias("total_ridership")
).orderBy(F.col("total_ridership").desc()).show()

spark.stop()
