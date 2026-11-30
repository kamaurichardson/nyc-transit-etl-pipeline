from spark_transform import create_spark_session
from pyspark.sql import functions as F
from pyspark.sql.window import Window

spark = create_spark_session()

df = spark.read.parquet(
    "data/processed/enriched_ridership"
)

print("Analytics input records:", df.count())


borough_summary = df.groupBy("borough").agg(
    F.sum("ridership").alias("total_ridership"),
    F.avg("ridership").alias("avg_ridership"),
    F.max("ridership").alias("max_ridership"),
    F.min("ridership").alias("min_ridership"),
    F.sum("transfers").alias("total_transfers"),
    F.count("*").alias("record_count"),
    F.countDistinct("station_complex_id").alias(
        "unique_stations"
    )
)

borough_summary = borough_summary.orderBy(
    F.col("total_ridership").desc()
)

print("\nBorough analytics:")

borough_summary.show(truncate=False)


station_summary = df.groupBy(
    "station_complex_id",
    "station_name",
    "borough"
).agg(
    F.sum("ridership").alias("total_ridership"),
    F.sum("transfers").alias("total_transfers"),
    F.count("*").alias("record_count")
)

station_summary = station_summary.orderBy(
    F.col("total_ridership").desc()
)

print("\nTop 10 stations by ridership:")

station_summary.show(10, truncate=False)


ranking_window = Window.partitionBy(
    "borough"
).orderBy(
    F.col("total_ridership").desc(),
    F.col("station_complex_id").asc()
)

ranked_stations = station_summary.withColumn(
    "borough_rank",
    F.row_number().over(ranking_window)
)

top_stations = ranked_stations.filter(
    F.col("borough_rank") <= 3
)

print("\nTop 3 stations in each borough:")

top_stations.orderBy(
    "borough",
    "borough_rank"
).show(15, truncate=False)


hourly_summary = df.groupBy(
    "borough",
    "date",
    "hour"
).agg(
    F.sum("ridership").alias("hourly_ridership")
)

print("\nHourly ridership:")

hourly_summary.orderBy(
    "borough",
    "date",
    "hour"
).show(20)


cumulative_window = (
    Window.partitionBy("borough", "date")
    .orderBy("hour")
    .rowsBetween(
        Window.unboundedPreceding,
        Window.currentRow
    )
)

hourly_summary = hourly_summary.withColumn(
    "cumulative_ridership",
    F.sum("hourly_ridership").over(
        cumulative_window
    )
)

print("\nCumulative daily ridership:")

hourly_summary.orderBy(
    "borough",
    "date",
    "hour"
).show(20)


hourly_window = Window.partitionBy(
    "borough",
    "date"
).orderBy("hour")

hourly_summary = hourly_summary.withColumn(
    "previous_observed_hour",
    F.lag("hour", 1).over(hourly_window)
)

hourly_summary = hourly_summary.withColumn(
    "previous_ridership",
    F.lag("hourly_ridership", 1).over(
        hourly_window
    )
)

hourly_summary = hourly_summary.withColumn(
    "ridership_change",
    F.when(
        F.col("hour") -
        F.col("previous_observed_hour") == 1,
        F.col("hourly_ridership") -
        F.col("previous_ridership")
    )
)

hourly_summary = hourly_summary.withColumn(
    "percent_change",
    F.when(
        (F.col("hour") -
         F.col("previous_observed_hour") == 1) &
        (F.col("previous_ridership") > 0),
        F.round(
            F.col("ridership_change") /
            F.col("previous_ridership") * 100,
            2
        )
    )
)

print("\nHourly ridership changes:")

hourly_summary.orderBy(
    "borough",
    "date",
    "hour"
).show(20, truncate=False)


print("\nRunning analytics validation:")

original_total = df.agg(
    F.sum("ridership")
).first()[0]

borough_total = borough_summary.agg(
    F.sum("total_ridership")
).first()[0]

station_total = station_summary.agg(
    F.sum("total_ridership")
).first()[0]

hourly_total = hourly_summary.agg(
    F.sum("hourly_ridership")
).first()[0]

assert original_total == borough_total
assert original_total == station_total
assert original_total == hourly_total

assert top_stations.filter(
    F.col("borough_rank") > 3
).count() == 0

assert ranked_stations.count() == (
    station_summary.count()
)

print("Original ridership:", original_total)
print("Borough ridership:", borough_total)
print("Station ridership:", station_total)
print("Hourly ridership:", hourly_total)

print("All analytics validation tests passed!")


borough_summary.write.mode("overwrite").parquet(
    "data/processed/borough_summary"
)

ranked_stations.write.mode("overwrite").parquet(
    "data/processed/station_rankings"
)

top_stations.write.mode("overwrite").parquet(
    "data/processed/top_stations"
)

hourly_summary.write.mode("overwrite").parquet(
    "data/processed/hourly_summary"
)

print("\nAnalytical datasets saved successfully.")


spark.stop()
