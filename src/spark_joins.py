from spark_transform import create_spark_session
from pyspark.sql import functions as F

spark = create_spark_session()

df = spark.read.parquet(
    "data/processed/spark_ridership"
)

print("Original records:", df.count())

df.show(5)


station_locations = df.select(
    "station_complex_id",
    "station_complex",
    "borough",
    "latitude",
    "longitude"
).dropDuplicates()

stations_df = station_locations.groupBy(
    "station_complex_id",
    "station_complex",
    "borough"
).agg(
    F.avg("latitude").alias("latitude"),
    F.avg("longitude").alias("longitude")
)

stations_df = stations_df.withColumnRenamed(
    "station_complex",
    "station_name"
)


print("\nStation dimension table:")

stations_df.show(10, truncate=False)

print("Station records:", stations_df.count())

# Verify that station IDs are unique
duplicate_ids = (
    stations_df.groupBy("station_complex_id")
    .count()
    .filter(F.col("count") > 1)
)

print("\nDuplicate station IDs:")

duplicate_ids.show(truncate=False)

print("\nNumber of duplicated station IDs:",
      duplicate_ids.count())

print("\nConflicting station records:")

stations_df.join(
    duplicate_ids.select("station_complex_id"),
    on="station_complex_id",
    how="inner"
).orderBy("station_complex_id").show(
    100, truncate=False
)

assert duplicate_ids.count() == 0, (
    "Station dimension contains duplicate IDs"
)

assert stations_df.filter(
    F.col("station_complex_id").isNull()).count() == 0


ridership_df = df.select(
    "station_complex_id",
    "transit_timestamp",
    "ridership",
    "transfers",
    "payment_method",
    "fare_class_category",
    "date",
    "hour"
)

print("\nRidership fact table:")

ridership_df.show(5)

print("Fact records:", ridership_df.count())


inner_df = ridership_df.join(
    stations_df,
    on="station_complex_id",
    how="inner"
)

print("\nInner join results:")

inner_df.show(5)

print("Inner join records:", inner_df.count())


left_df = ridership_df.join(
    stations_df,
    on="station_complex_id",
    how="left"
)

print("\nLeft join records:", left_df.count())


unmatched_df = ridership_df.join(
    stations_df,
    on="station_complex_id",
    how="left_anti"
)

print("\nUnmatched station records:")

unmatched_df.show()

print("Unmatched records:", unmatched_df.count())


print("\nRunning join validation:")

assert ridership_df.count() == inner_df.count()

assert ridership_df.count() == left_df.count()

assert unmatched_df.count() == 0

original_total = ridership_df.agg(
    F.sum("ridership")
).first()[0]

joined_total = left_df.agg(
    F.sum("ridership")
).first()[0]

assert original_total == joined_total

print("All join validation tests passed!")

stations_df.write.mode("overwrite").parquet(
    "data/processed/station_dimension"
)

ridership_df.write.mode("overwrite").parquet(
    "data/processed/ridership_fact"
)

left_df.write.mode("overwrite").parquet(
    "data/processed/enriched_ridership"
)

print("Fact, dimension and joined datasets saved.")

spark.stop()
