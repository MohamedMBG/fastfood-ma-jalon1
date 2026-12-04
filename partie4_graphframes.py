from graphframes import GraphFrame
from graphframes.lib import AggregateMessages as AM
from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.appName("FastFood.ma Jalon 1 - P4 GraphFrames").getOrCreate()
sc = spark.sparkContext
sc.setLogLevel("WARN")
sc.setCheckpointDir("s3a://lake/checkpoints/jalon1-graph")
orders = spark.read.parquet("s3a://lake/silver/orders_history/").where(F.col("status") == "DELIVERED")
customers = orders.select(F.col("customer_id").alias("id"), F.lit("client").alias("type")).distinct()
restaurants = orders.select(F.col("restaurant_id").alias("id"), F.lit("restaurant").alias("type"), "city", "category").distinct()
vertices = customers.unionByName(restaurants, allowMissingColumns=True).cache()
edges = orders.groupBy(F.col("customer_id").alias("src"), F.col("restaurant_id").alias("dst")).agg(
    F.count("*").alias("commandes"), F.sum("amount_mad").alias("ca_mad"),
).cache()
graph = GraphFrame(vertices, edges)
n_vertices, n_edges = vertices.count(), edges.count()
assert n_vertices > 0 and n_edges > 0
print(f"VERTICES={n_vertices} EDGES={n_edges}", flush=True)
print("TOP_10_RESTAURANTS_PAR_DEGRE_ENTRANT")
graph.inDegrees.orderBy(F.desc("inDegree"), "id").show(10, False)
print("TOP_10_CLIENTS_PAR_DEGRE_SORTANT")
graph.outDegrees.orderBy(F.desc("outDegree"), "id").show(10, False)

print("TOP_10_RESTAURANTS_PAGERANK")
rank = graph.pageRank(resetProbability=0.15, maxIter=10).vertices
rank.where(F.col("type") == "restaurant").select("id", "pagerank").orderBy(F.desc("pagerank"), "id").show(10, False)
print("COMPARAISON_TOP_5_PAR_VOLUME")
edges.groupBy("dst").agg(F.sum("commandes").alias("livraisons")).orderBy(F.desc("livraisons"), "dst").show(5, False)

# The GraphX backend avoids the expanding SQL plan of the default algorithm on this local cluster.
components = graph.connectedComponents(algorithm="graphx").groupBy("component").count().cache()
n_components = components.count()
largest = components.agg(F.max("count")).first()[0]
assert n_components >= 1 and largest <= n_vertices
print(f"COMPOSANTES={n_components} PLUS_GRANDE={largest}", flush=True)
components.unpersist()

motifs = graph.find("(c)-[e1]->(r1); (c)-[e2]->(r2)").where(
    (F.col("r1.id") < F.col("r2.id")) & (F.col("r1.category") == F.col("r2.category"))
).select(F.col("c.id").alias("client"), F.col("r1.id").alias("restaurant_1"),
         F.col("r2.id").alias("restaurant_2"), F.col("r1.category").alias("category"))
print("EXEMPLES_MOTIFS")
motifs.orderBy("client", "restaurant_1", "restaurant_2").show(5, False)
example = motifs.orderBy("client", "category").first()
if example:
    visited = edges.where(F.col("src") == example.client).select(F.col("dst").alias("id"))
    print(f"RECOMMANDATIONS_CLIENT={example.client} CATEGORIE={example.category}")
    restaurants.where(F.col("category") == example.category).join(visited, "id", "left_anti").orderBy("id").show(5, False)

aggregate = graph.aggregateMessages(F.sum(AM.msg).alias("ca_mad"), sendToDst=AM.edge["ca_mad"])
expected = edges.groupBy(F.col("dst").alias("id")).agg(F.sum("ca_mad").alias("ca_mad"))
assert aggregate.exceptAll(expected).count() == 0 and expected.exceptAll(aggregate).count() == 0
print("CA_AGGREGATE_MESSAGES = CA_GROUPBY")
aggregate.orderBy(F.desc("ca_mad"), "id").show(10, False)
print(f"P4_OK APP_ID={sc.applicationId}", flush=True)
spark.stop()
