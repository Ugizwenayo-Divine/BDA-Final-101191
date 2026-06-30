import os

os.environ["JAVA_HOME"] = "/Library/Java/JavaVirtualMachines/zulu-17.jdk/Contents/Home"
os.environ["PATH"] = os.environ["JAVA_HOME"] + "/bin:" + os.environ["PATH"]

import findspark

findspark.init()

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import *
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    LongType,
    MapType,
    ArrayType,
)
from pyspark.sql.functions import to_timestamp

spark = (
    SparkSession.builder.appName("EcommerceAnalytics")
    .config("spark.driver.memory", "6g")
    .config("spark.driver.maxResultSize", "4g")
    .config("spark.sql.shuffle.partitions", "4")
    .config("spark.hadoop.fs.defaultFS", "file:///")
    .config("spark.sql.jsonGenerator.ignoreNullFields", "false")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")
print("Spark started successfully!")

# Load data
products_df = spark.read.json("../data/products.json")
users_df = spark.read.json("../data/users.json")
transactions_df = spark.read.json("../data/transactions.json")

session_schema = StructType(
    [
        StructField("session_id", StringType(), True),
        StructField("user_id", StringType(), True),
        StructField("start_time", StringType(), True),
        StructField("end_time", StringType(), True),
        StructField("duration_seconds", LongType(), True),
        StructField("conversion_status", StringType(), True),
        StructField("referrer", StringType(), True),
        StructField(
            "device_profile",
            StructType(
                [
                    StructField("type", StringType(), True),
                    StructField("os", StringType(), True),
                    StructField("browser", StringType(), True),
                ]
            ),
            True,
        ),
        StructField(
            "geo_data",
            StructType(
                [
                    StructField("country", StringType(), True),
                    StructField("city", StringType(), True),
                    StructField("state", StringType(), True),
                    StructField("ip_address", StringType(), True),
                ]
            ),
            True,
        ),
        StructField("cart_contents", MapType(StringType(), StringType()), True),
        StructField("page_views", ArrayType(StringType()), True),
        StructField("viewed_products", ArrayType(StringType()), True),
    ]
)
sessions_df = spark.read.schema(session_schema).json("../data/sessions/*.json")

# Clean data

# Clean users
# Remove duplicates
clean_users_df = users_df.dropDuplicates(["user_id"])
# Format dates
clean_users_df = clean_users_df.withColumn("registration_date", to_timestamp("registration_date")).withColumn(
    "last_active", to_timestamp("last_active")
)

# Clean Products
# Remove inactive products
clean_products_df = products_df.filter(products_df.is_active == True)
# Fill missing stock
clean_products_df = clean_products_df.fillna({"current_stock": 0})

# Clean Transactions
# Convert timestamps
clean_transactions_df = transactions_df.withColumn("timestamp", to_timestamp("timestamp"))
# Remove duplicate
clean_transactions_df = clean_transactions_df.dropDuplicates(["transaction_id"])
# Filter completed orders only
clean_transactions_df = clean_transactions_df.filter(clean_transactions_df.status.isin("completed", "shipped"))

# Clean sessions
# Convert timestamps
clean_sessions_df = sessions_df.withColumn("start_time", to_timestamp("start_time")).withColumn(
    "end_time", to_timestamp("end_time")
)
# Remove duplicates
clean_sessions_df = clean_sessions_df.dropDuplicates(["session_id"])
# Fill missing duration
clean_sessions_df = clean_sessions_df.fillna({"duration_seconds": 0})

# Save cleaned data
clean_users_df.write.mode("overwrite").json("cleaned/users")

clean_products_df.write.mode("overwrite").json("cleaned/products")

clean_transactions_df.write.mode("overwrite").json("cleaned/transactions")

clean_sessions_df.write.mode("overwrite").json("cleaned/sessions")
