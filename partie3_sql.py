from time import perf_counter

from pyspark.sql import SparkSession, functions as F, types as T

spark = SparkSession.builder.appName("FastFood.ma Jalon 1 - P3 SQL").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
orders_schema = T.StructType([
    T.StructField("order_id", T.StringType()), T.StructField("restaurant_id", T.StringType()),
    T.StructField("customer_id", T.StringType()), T.StructField("city", T.StringType()),
    T.StructField("status", T.StringType()), T.StructField("amount_mad", T.DecimalType(12, 2)),
    T.StructField("items_count", T.IntegerType()), T.StructField("distance_km", T.DoubleType()),
    T.StructField("courier_id", T.StringType()), T.StructField("event_time", T.TimestampType()),
])
restaurants_schema = T.StructType([
    T.StructField("restaurant_id", T.StringType()), T.StructField("name", T.StringType()),
    T.StructField("city", T.StringType()), T.StructField("category", T.StringType()),
    T.StructField("latitude", T.DoubleType()), T.StructField("longitude", T.DoubleType()),
])
orders = spark.read.schema(orders_schema).json("s3a://lake/bronze/history/orders_history.jsonl")
restaurants = spark.read.schema(restaurants_schema).option("multiLine", "true").json("s3a://lake/bronze/reference/restaurants.json")
assert restaurants.count() == 200
deliveries = orders.where(F.col("status") == "DELIVERED")
deliveries.createOrReplaceTempView("deliveries")
start = perf_counter()
by_city = deliveries.groupBy("city").agg(F.sum("amount_mad").alias("ca_mad")).orderBy("city")
df_ca = by_city.collect()
df_seconds = perf_counter() - start
start = perf_counter()
sql_ca = spark.sql("SELECT city, SUM(amount_mad) AS ca_mad FROM deliveries GROUP BY city ORDER BY city").collect()
sql_seconds = perf_counter() - start
assert df_ca == sql_ca and len(df_ca) == 4
print("CA_PAR_VILLE (DATAFRAME = SQL)")
for row in df_ca:
    print(f"{row.city} | {row.ca_mad}")
print(f"DATAFRAME_SECONDS={df_seconds:.3f} SQL_SECONDS={sql_seconds:.3f}")

enriched = deliveries.join(F.broadcast(restaurants.drop("city")), "restaurant_id")
print("EXPLAIN_JOIN_BEGIN", flush=True)
enriched.explain(True)
print("EXPLAIN_JOIN_END", flush=True)
print("CA_PAR_CATEGORIE_ET_VILLE")
enriched.groupBy("city", "category").agg(F.sum("amount_mad").alias("ca_mad")).orderBy("city", "category").show(20, truncate=False)

@F.udf("string")
def distance_band(distance):
    if distance is None:
        return None
    return "court" if distance < 2 else "moyen" if distance <= 5 else "long"

distance = F.col("distance_km")
native = F.when(distance.isNull(), F.lit(None).cast("string")).when(distance < 2, "court").when(distance <= 5, "moyen").otherwise("long")
distances = enriched.select(distance).cache()
distances.count()

def band_counts(expr):
    start = perf_counter()
    rows = distances.select(expr.alias("distance_band")).groupBy("distance_band").count().orderBy("distance_band").collect()
    return rows, perf_counter() - start

udf_rows, udf_sec = band_counts(distance_band(distance))
native_rows, native_sec = band_counts(native)
assert udf_rows == native_rows
print(f"UDF_SECONDS={udf_sec:.3f} WHEN_SECONDS={native_sec:.3f}")
distances.unpersist()
silver = "s3a://lake/silver/orders_history/"
enriched.withColumn("distance_band", native).write.mode("overwrite").partitionBy("city").parquet(silver)
silver_df = spark.read.parquet(silver)
assert silver_df.count() == deliveries.count()
assert silver_df.select("city").distinct().count() == 4
print(f"P3_OK APP_ID={spark.sparkContext.applicationId} SILVER={silver}", flush=True)
spark.stop()
