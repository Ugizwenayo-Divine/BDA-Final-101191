import os

os.environ["JAVA_HOME"] = "/Library/Java/JavaVirtualMachines/zulu-17.jdk/Contents/Home"
os.environ["PATH"] = os.environ["JAVA_HOME"] + "/bin:" + os.environ["PATH"]

import findspark

findspark.init()

from pyspark.sql import SparkSession

spark = (
    SparkSession.builder.appName("EcommerceAnalytics")
    .config("spark.driver.memory", "4g")
    .config("spark.hadoop.fs.defaultFS", "file:///")
    .getOrCreate()
)

users_df = spark.read.json("cleaned/users")
products_df = spark.read.json("cleaned/products")
transactions_df = spark.read.json("cleaned/transactions")
sessions_df = spark.read.json("cleaned/sessions")

users_df.createOrReplaceTempView("users")
products_df.createOrReplaceTempView("products")
transactions_df.createOrReplaceTempView("transactions")
sessions_df.createOrReplaceTempView("sessions")

# TOP SELLING PRODUCTS
print("\nTOP SELLING PRODUCTS")
top_products = spark.sql("""
    SELECT
        p.name AS product_name,
        SUM(t.subtotal) AS total_revenue,
        SUM(t.quantity) AS total_quantity
    FROM (
        SELECT
            ti.product_id AS product_id,
            ti.subtotal   AS subtotal,
            ti.quantity   AS quantity
        FROM transactions
        LATERAL VIEW explode(items) exploded_items AS ti
    ) t
    JOIN products p ON t.product_id = p.product_id
    GROUP BY p.name
    ORDER BY total_revenue DESC
    LIMIT 10
""")

top_products.show()
top_products.write.mode("overwrite").json("output/top_products")

# REVENUE BY CATEGORY
print("\nREVENUE BY CATEGORY")
revenue_by_category = spark.sql("""
SELECT
       p.category_id,
       COUNT(DISTINCT t.transaction_id) as total_transactions,
       SUM(t.subtotal)                  as total_revenue,
       AVG(t.unit_price)                as avg_price
   FROM (
       SELECT
           trans.transaction_id,
           trans.status,
           i.product_id  as product_id,
           i.subtotal    as subtotal,
           i.unit_price  as unit_price,
           i.quantity    as quantity
       FROM transactions trans
       LATERAL VIEW explode(trans.items) tmp AS i
       WHERE trans.status = 'completed'
   ) t
   JOIN products p ON t.product_id = p.product_id
   GROUP BY p.category_id
   ORDER BY total_revenue DESC
""")
revenue_by_category.show(truncate=False)
revenue_by_category.write.mode("overwrite").json("output/revenue_by_category")

# USER SPENDING SEGMENTATION
print("\nUSER SPENDING SEGMENTATION")
user_segmentation = spark.sql("""
	SELECT
      user_id,
      COUNT(*) AS orders,
      ROUND(SUM(total), 2) AS total_spent,
      CASE
          WHEN COUNT(*) >= 50 AND SUM(total) >= 50000 THEN 'VIP'
          WHEN COUNT(*) >= 30 AND SUM(total) >= 25000 THEN 'HIGH'
          WHEN COUNT(*) >= 10 AND SUM(total) >= 10000 THEN 'MEDIUM'
          ELSE 'LOW'
      END AS segment
  FROM transactions
  GROUP BY user_id
  ORDER BY total_spent DESC
""")

user_segmentation.show()
user_segmentation.write.mode("overwrite").json("output/user_segmentation")

# COHORT ANALYSIS
print("\nCOHORT ANALYSIS")
cohort_analysis = spark.sql("""
	SELECT
    DATE_FORMAT(u.registration_date, 'yyyy-MM') AS cohort_month,
    DATE_FORMAT(t.timestamp, 'yyyy-MM') AS purchase_month,
    SUM(t.total) AS revenue
FROM users u
JOIN transactions t
    ON u.user_id = t.user_id
GROUP BY
    cohort_month,
    purchase_month
ORDER BY cohort_month, purchase_month
LIMIT 10
""")

cohort_analysis.show()
cohort_analysis.write.mode("overwrite").json("output/cohort_analysis")

# SESSION → PURCHASE FUNNEL
print("\nSESSION → PURCHASE FUNNEL")
sessions_funnel = spark.sql("""
	SELECT
    s.user_id,
    COUNT(DISTINCT s.session_id) AS sessions,
    COUNT(t.transaction_id) AS purchases,
    SUM(s.duration_seconds) AS total_time
FROM sessions s
LEFT JOIN transactions t
    ON s.user_id = t.user_id
GROUP BY s.user_id
LIMIT 10
""")

sessions_funnel.show()
sessions_funnel.write.mode("overwrite").json("output/sessions_funnel")
