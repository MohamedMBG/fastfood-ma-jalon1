import tempfile
from pathlib import Path

import boto3
from botocore.config import Config
from pyspark.sql import SparkSession

from producer import generate

s3 = boto3.client(
    "s3", endpoint_url="http://minio:9000", region_name="us-east-1",
    aws_access_key_id="fastfoodlocal", aws_secret_access_key="fastfood-local-demo",
    config=Config(s3={"addressing_style": "path"}),
)
bucket = "lake"
if bucket not in {item["Name"] for item in s3.list_buckets()["Buckets"]}:
    s3.create_bucket(Bucket=bucket)
print(f"BUCKET={bucket}", flush=True)
with tempfile.TemporaryDirectory() as temp:
    path = Path(temp)
    generate(50000, path)
    s3.upload_file(str(path / "orders_history.jsonl"), bucket, "bronze/history/orders_history.jsonl")
    s3.upload_file(str(path / "restaurants.json"), bucket, "bronze/reference/restaurants.json")
    for key in ("bronze/history/orders_history.jsonl", "bronze/reference/restaurants.json"):
        assert s3.head_object(Bucket=bucket, Key=key)["ContentLength"] > 0
        print(f"MINIO=s3a://{bucket}/{key}", flush=True)

spark = SparkSession.builder.appName("FastFood.ma Jalon 1 - P1 Cluster").getOrCreate()
sc = spark.sparkContext
print(f"SPARK_VERSION={spark.version} MASTER={sc.master} APP={sc.appName} DEFAULT_PARALLELISM={sc.defaultParallelism}", flush=True)
assert spark.version.startswith("3.5.") and sc.master == "spark://spark-master:7077"
assert sc.parallelize(range(12), 2).sum() == 66
print(f"P1_OK APP_ID={sc.applicationId}", flush=True)
spark.stop()
