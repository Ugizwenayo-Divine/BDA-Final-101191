import os

os.environ["JAVA_HOME"] = "/Library/Java/JavaVirtualMachines/zulu-17.jdk/Contents/Home"
os.environ["PATH"] = os.environ["JAVA_HOME"] + "/bin:" + os.environ["PATH"]

import findspark

findspark.init()

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.functions import col, sum as spark_sum, count, to_date, desc, explode
import matplotlib.pyplot as plt
import pandas as pd

spark = (
    SparkSession.builder.appName("EcommerceAnalytics")
    .config("spark.driver.memory", "4g")
    .config("spark.hadoop.fs.defaultFS", "file:///")
    .getOrCreate()
)

user_segmentation = spark.read.json("../spark/output/user_segmentation")
drop_off_metrics = spark.read.json("../spark/output/drop_off_metrics")
funnel_metrics = spark.read.json("../spark/output/funnel_metrics")
product_recommendations = spark.read.json("../spark/output/product_recommendations")
revenue_by_category = spark.read.json("../spark/output/revenue_by_category")
transactions_df = spark.read.json("../spark/cleaned/transactions")

# VISUALIZATIONS

# 1. Conversion Funnel
metrics = funnel_metrics.collect()[0]
views = metrics["views"]
cart_additions = metrics["cart_additions"]
purchases = metrics["purchases"]
funnel_pd = pd.DataFrame(
    {"Stage": ["Views", "Cart Additions", "Purchases"], "Count": [views, cart_additions, purchases]}
)

plt.figure(figsize=(8, 6))
plt.bar(funnel_pd["Stage"], funnel_pd["Count"])
plt.title("Conversion Funnel")
plt.ylabel("Number of Sessions")
plt.tight_layout()
plt.savefig("output/conversion_funnel.png")
plt.close()

print("Saved conversion_funnel.png")

# User segmentation
user_pd = user_segmentation.limit(10000).toPandas()
user_counts = user_pd["segment"].value_counts()

plt.figure(figsize=(8, 6))
plt.pie(user_counts.values, labels=user_counts.index, autopct="%1.1f%%")
plt.title("User Segmentation Distribution")
plt.tight_layout()
plt.savefig("output/user_segmentation.png")
plt.close()
print("Saved user_segmentation.png")

# Revenue Over Time
revenue_df = (
    transactions_df.withColumn("date", to_date("timestamp"))
    .groupBy("date")
    .agg(spark_sum("total").alias("revenue"))
    .orderBy("date")
)

revenue_pd = revenue_df.toPandas()

plt.figure(figsize=(12, 6))
plt.plot(revenue_pd["date"], revenue_pd["revenue"], marker="o")
plt.xticks(rotation=45)
plt.title("Revenue Over Time")
plt.xlabel("Date")
plt.ylabel("Revenue")
plt.tight_layout()
plt.savefig("output/revenue_over_time.png")
plt.close()

print("Saved revenue_over_time.png")

# Top Selling Products.

top_products = (
    transactions_df.select(explode("items").alias("item"))
    .groupBy(col("item.product_id"))
    .agg(count("*").alias("purchases"))
    .orderBy(desc("purchases"))
    .limit(10)
)
top_pd = top_products.toPandas()

plt.figure(figsize=(12, 6))
plt.bar(top_pd["product_id"], top_pd["purchases"])
plt.xticks(rotation=90)
plt.title("Top Selling Products")
plt.xlabel("Product")
plt.ylabel("Purchases")
plt.tight_layout()
plt.savefig("output/top_products.png")
plt.close()

print("Saved top_products.png")

# Product recommendations.
recommendations_pd = product_recommendations.limit(10000).toPandas()
recommendation_result = recommendations_pd.sort_values("frequency", ascending=False).head(10)
recommendation_result["pair"] = recommendation_result["product_a"] + " + " + recommendation_result["product_b"]
plt.figure(figsize=(10, 5))
plt.barh(recommendation_result["pair"], recommendation_result["frequency"])
plt.title("Top Product Pairs Bought Together")
plt.xlabel("Times Bought Together")
plt.ylabel("Frequency")
plt.xticks(rotation=45)
plt.tight_layout()
plt.savefig("output/product_recommendations.png")
plt.close()

print("Saved products_recommendations.png")

# Revenue by category.
revenue_by_category_pd = revenue_by_category.toPandas()
revenue_by_category_result = revenue_by_category_pd.sort_values("total_revenue", ascending=False)

plt.figure(figsize=(10, 5))

plt.bar(revenue_by_category_result["category_id"], revenue_by_category_result["total_revenue"])

plt.title("Revenue by Category")
plt.xlabel("Category")
plt.ylabel("Total Revenue")
plt.xticks(rotation=45)
plt.tight_layout()
plt.savefig("output/revenue_by_category.png")
plt.close()

print("Saved revenue_by_category.png")
