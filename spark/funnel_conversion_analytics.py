import os

os.environ["JAVA_HOME"] = "/Library/Java/JavaVirtualMachines/zulu-17.jdk/Contents/Home"
os.environ["PATH"] = os.environ["JAVA_HOME"] + "/bin:" + os.environ["PATH"]

import findspark

findspark.init()

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit, sum as spark_sum, count, when
import happybase
import json
from pyspark.sql.functions import *

spark = (
    SparkSession.builder.appName("Funnel Conversion Analysis")
    .config("spark.driver.memory", "4g")
    .config("spark.sql.shuffle.partitions", "4")
    .config("spark.hadoop.fs.defaultFS", "file:///")
    .config("spark.jars.packages", "org.mongodb.spark:mongo-spark-connector_2.12:10.3.0")
    .config("spark.mongodb.read.connection.uri", "mongodb://localhost:27017/ecommerce")
    .config("spark.python.worker.reuse", "true")
    .config("spark.executor.heartbeatInterval", "60s")
    .config("spark.network.timeout", "120s")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")
print("Spark started successfully!")
rows = []
try:
    connection = happybase.Connection(host="localhost", port=9090, timeout=5000)
    table = connection.table("user_sessions")

    for key, data in table.scan(limit=60000):
        key_str = key.decode()
        user_id = key_str.split("#")[0]

        cart_raw = data.get(b"activity:cart_contents", b"").decode()
        try:
            cart_count = len(json.loads(cart_raw)) if cart_raw else 0
        except:
            cart_count = 1 if cart_raw else 0

        row = {
            "row_key": key_str,
            "session_id": data.get(b"session_info:session_id", b"").decode(),
            "user_id": user_id,
            "duration": int(data.get(b"session_info:duration_seconds", b"0").decode() or "0"),
            "conversion_status": data.get(b"session_info:conversion_status", b"").decode(),
            "cart_items_count": cart_count,
            "device_type": data.get(b"device:type", b"").decode(),
            "browser": data.get(b"device:browser", b"").decode(),
            "country": data.get(b"geo:country", b"").decode(),
        }
        rows.append(row)
    connection.close()
except Exception as e:
    rows = None
if rows is not None and len(rows) > 0:
    sessions_df = spark.createDataFrame(rows).repartition(20).cache()
else:
    sessions_df = spark.read.json("./cleaned/sessions")

sessions_df.printSchema()
sessions_df.show(5)

try:
    transactions_df = (
        spark.read.format("mongodb").option("database", "ecommerce").option("collection", "transactions").load()
    )
except Exception as e:
    transactions_df = spark.read.json("./cleaned/transactions")

sessions_df = sessions_df.fillna({"cart_items_count": 0})

transactions_df = transactions_df.filter(col("session_id").isNotNull())
# Product Views
views_df = sessions_df.select("session_id", "user_id").withColumn("view_stage", lit(1))
# Cart Additions
cart_df = (
    sessions_df.filter(col("cart_items_count") > 0).select("session_id", "user_id").withColumn("cart_stage", lit(1))
)

purchase_df = transactions_df.select("session_id", "user_id").distinct().withColumn("purchase_stage", lit(1))

funnel_df = views_df.join(cart_df, ["session_id", "user_id"], "left").join(
    purchase_df, ["session_id", "user_id"], "left"
)

funnel_df = funnel_df.fillna({"cart_stage": 0, "purchase_stage": 0})
print("\nFUNNEL DATA")
funnel_df.show(10, truncate=False)

metrics_df = funnel_df.agg(
    spark_sum("view_stage").alias("views"),
    spark_sum("cart_stage").alias("cart_additions"),
    spark_sum("purchase_stage").alias("purchases"),
)

# Extract Metrics
metrics = metrics_df.collect()[0]

views = metrics["views"]
cart_additions = metrics["cart_additions"]
purchases = metrics["purchases"]

# Conversion Rates
view_to_cart = cart_additions / views if views > 0 else 0
view_to_purchase = purchases / views if views > 0 else 0
cart_to_purchase = purchases / cart_additions if cart_additions > 0 else 0

print("\nFUNNEL METRICS")
metrics_df.show()

print("\nFUNNEL METRICS -> CONVERSION RATES")
print(f"View -> Cart Conversion: {view_to_cart:.2%}")
print(f"View -> Purchase Conversion: {view_to_purchase:.2%}")
print(f"Cart -> Purchase Conversion: {cart_to_purchase:.2%}")

# User-Level Funnel Analysis
user_funnel = funnel_df.groupBy("user_id").agg(
    count("*").alias("sessions"),
    spark_sum("cart_stage").alias("cart_sessions"),
    spark_sum("purchase_stage").alias("purchase_sessions"),
)

print("\nUSER FUNNEL ANALYSIS")
user_funnel.show(10, truncate=False)

# Drop-Off Analysis
drop_off_df = funnel_df.withColumn(
    "dropped_after_view", when((col("cart_stage") == 0) & (col("purchase_stage") == 0), 1).otherwise(0)
).withColumn("dropped_after_cart", when((col("cart_stage") == 1) & (col("purchase_stage") == 0), 1).otherwise(0))

drop_off_metrics = drop_off_df.agg(
    spark_sum("dropped_after_view").alias("drop_after_view"), spark_sum("dropped_after_cart").alias("drop_after_cart")
)

print("\nDROP OFF ANALYSIS")
drop_off_metrics.show()

# Save Results
metrics_df.write.mode("overwrite").json("output/funnel_metrics")
user_funnel.write.mode("overwrite").json("output/user_funnel")
drop_off_metrics.write.mode("overwrite").json("output/drop_off_metrics")

print("\nResults saved successfully.")
spark.stop()
