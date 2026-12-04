import json
from decimal import Decimal
from operator import add
from time import perf_counter

from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("FastFood.ma Jalon 1 - P2 RDD").getOrCreate()
sc = spark.sparkContext
sc.setLogLevel("WARN")

def add_totals(a, b):
    return a[0] + b[0], a[1] + b[1]

lines = sc.textFile("s3a://lake/bronze/history/orders_history.jsonl")
assert lines.count() == 50000
delivered = lines.map(json.loads).filter(lambda event: event["status"] == "DELIVERED")
by_city = (
    delivered.map(lambda event: (event["city"], (int(Decimal(str(event["amount_mad"])) * 100), 1)))
    .reduceByKey(add_totals)
)
print("LINEAGE_RDD")
print(by_city.toDebugString().decode())
start = perf_counter()
totals = sorted(by_city.collect())
seconds = perf_counter() - start
assert len(totals) == 4
print("VILLE | LIVREES | CA_MAD | PANIER_MOYEN_MAD")
for city, (cents, count) in totals:
    print(f"{city} | {count} | {Decimal(cents) / 100:.2f} | {Decimal(cents) / (100 * count):.2f}")
ranking = delivered.map(lambda e: (e["restaurant_id"], 1)).reduceByKey(add)
print("TOP_5_RESTAURANTS (COMMANDES LIVREES)")
for restaurant, count in ranking.takeOrdered(5, key=lambda x: (-x[1], x[0])):
    print(f"{restaurant} | {count}")
print(f"RDD_SECONDS={seconds:.3f}")
print(f"P2_OK APP_ID={sc.applicationId}", flush=True)
spark.stop()
