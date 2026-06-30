import os

os.environ["JAVA_HOME"] = "/Library/Java/JavaVirtualMachines/zulu-17.jdk/Contents/Home"
os.environ["PATH"] = os.environ["JAVA_HOME"] + "/bin:" + os.environ["PATH"]

# import findspark
# findspark.init()

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.functions import explode, col

spark = (
    SparkSession.builder.appName("EcommerceAnalytics")
    .config("spark.driver.memory", "4g")
    .config("spark.hadoop.fs.defaultFS", "file:///")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")
print("Spark started successfully!")

transactions_df = spark.read.json("cleaned/transactions")
users_df = spark.read.json("cleaned/users")
# Extract product items
items_df = transactions_df.select("transaction_id", explode("items").alias("item"))

# Keep only product_id
items_df = items_df.select("transaction_id", items_df.item.product_id.alias("product_id"))
# Create product pairs per transaction
a = items_df.alias("a")
b = items_df.alias("b")

pairs_df = a.join(b, "transaction_id")
# Remove duplicates + self-pairs
pairs_df = pairs_df.filter(col("a.product_id") < col("b.product_id"))
# Count frequency of co-purchases
recommendations_df = pairs_df.groupBy("a.product_id", "b.product_id").count()
# Rename columns
recommendations_df = recommendations_df.select(
    col("a.product_id").alias("product_a"), col("b.product_id").alias("product_b"), col("count").alias("frequency")
)
# Sort top recommendations
recommendations_df = recommendations_df.orderBy(col("frequency").desc())
recommendations_df.show(10, truncate=False)
# # Save
recommendations_df.write.mode("overwrite").json("output/product_recommendations")
