
from spark_transform import create_spark_session
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType
)

spark = create_spark_session()

schema = StructType([
    StructField("station_complex_id", StringType(), True),
    StructField("borough", StringType(), True),
    StructField("ridership", StringType(), True),
    StructField("transfers", StringType(), True),
    StructField("transit_timestamp", StringType(), True)
])

df = spark.read.json(
    "tests/dirty_ridership.json",
    schema=schema,
    multiLine=True
)

print("Original records:", df.count())

df.show(truncate=False)
df.printSchema()


print("\nMissing values by column:")

df.select([
    F.count(
        F.when(F.col(column).isNull(), 1)
    ).alias(column)
    for column in df.columns
]).show()

print("\nDuplicate records:")

duplicate_count = df.count() - df.dropDuplicates().count()

print("Duplicates:", duplicate_count)


print("\nStandardizing borough names:")

df = df.withColumn(
    "borough",
    F.initcap(F.trim(F.col("borough")))
)

df = df.withColumn(
    "borough",
    F.when(
        F.col("borough") == "",
        F.lit(None)
    ).otherwise(F.col("borough"))
)

df.show(truncate=False)


print("\nConverting data types:")

df = (
    df.withColumn(
        "station_complex_id",
        F.col("station_complex_id").try_cast("long")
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
        "transit_timestamp",
        F.try_to_timestamp("transit_timestamp")
    )
)

df.printSchema()
df.show(truncate=False)


print("\nApplying data validation rules:")

valid_boroughs = [
    "Manhattan",
    "Brooklyn",
    "Queens",
    "Bronx",
    "Staten Island"
]

df = df.withColumn(
    "validation_error",

    F.when(
        F.col("station_complex_id").isNull(),
        "Invalid station ID"
    )
    .when(
        F.col("borough").isNull(),
        "Missing borough"
    )
    .when(
        ~F.col("borough").isin(valid_boroughs),
        "Invalid borough"
    )
    .when(
        F.col("ridership").isNull(),
        "Missing or invalid ridership"
    )
    .when(
        F.col("transfers").isNull(),
        "Missing or invalid transfers"
    )
    .when(
        F.col("transit_timestamp").isNull(),
        "Invalid timestamp"
    )
    .when(
        F.col("ridership") < 0,
        "Negative ridership"
    )
    .when(
        F.col("transfers") < 0,
        "Negative transfers"
    )
    .when(
        F.col("transfers") > F.col("ridership"),
        "Transfers exceed ridership"
    )
    .otherwise(F.lit(None))
)

df.show(truncate=False)


valid_df = df.filter(
    F.col("validation_error").isNull()
)

rejected_df = df.filter(
    F.col("validation_error").isNotNull()
)

print("\nValid records before deduplication:")
valid_df.show(truncate=False)

print("\nRejected records:")
rejected_df.show(truncate=False)

# Remove duplicates from valid records
cleaned_df = valid_df.dropDuplicates()

# Remove the unnecessary validation column
cleaned_df = cleaned_df.drop("validation_error")

print("\nFinal cleaned records:")
cleaned_df.show(truncate=False)


original_count = df.count()
valid_count = valid_df.count()
rejected_count = rejected_df.count()
cleaned_count = cleaned_df.count()

duplicates_removed = valid_count - cleaned_count

quality_score = (
    cleaned_count / original_count * 100
    if original_count > 0
    else 0
)

print("\n===== DATA QUALITY REPORT =====")

print("Original records:", original_count)
print("Valid records before deduplication:", valid_count)
print("Rejected records:", rejected_count)
print("Duplicates removed:", duplicates_removed)
print("Final cleaned records:", cleaned_count)
print(f"Clean record rate: {quality_score:.2f}%")

print("\nRejection reasons:")

rejected_df.groupBy("validation_error").count().orderBy(
    F.col("count").desc()
).show(truncate=False)


print("\nRunning data validation tests:")

assert original_count == 10
assert rejected_count == 7
assert duplicates_removed == 1
assert cleaned_count == 2

assert original_count == (
    cleaned_count
    + rejected_count
    + duplicates_removed
)

assert cleaned_df.filter(
    F.col("ridership") < 0
).count() == 0

assert cleaned_df.filter(
    F.col("borough").isNull()
).count() == 0

assert cleaned_df.filter(
    F.col("borough") == "Brooklyn"
).count() == 1

assert cleaned_df.agg(
    F.sum("ridership")
).first()[0] == 350.0

print("All validation tests passed!")


cleaned_df.write.mode("overwrite").parquet(
    "data/processed/validation_cleaned"
)

rejected_df.write.mode("overwrite").parquet(
    "data/processed/validation_rejected"
)

print("\nCleaned and rejected datasets saved successfully.")


spark.stop()
