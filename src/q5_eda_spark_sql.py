from pyspark.sql import SparkSession
from pyspark.sql.functions import sum, count, month, year

# ------------------------------------------------
# Initialize Spark
# ------------------------------------------------
spark = SparkSession.builder \
    .appName("EDA using Spark SQL") \
    .master("local[*]") \
    .getOrCreate()

# ------------------------------------------------
# Load Datasets
# ------------------------------------------------
orders = spark.read.csv(
    "data/olist_orders_dataset.csv",
    header=True,
    inferSchema=True
)

items = spark.read.csv(
    "data/olist_order_items_dataset.csv",
    header=True,
    inferSchema=True
)

products = spark.read.csv(
    "data/olist_products_dataset.csv",
    header=True,
    inferSchema=True
)

translation = spark.read.csv(
    "data/product_category_name_translation.csv",
    header=True,
    inferSchema=True
)

# ------------------------------------------------
# Create SQL Views
# ------------------------------------------------
orders.createOrReplaceTempView("orders")
items.createOrReplaceTempView("items")
products.createOrReplaceTempView("products")
translation.createOrReplaceTempView("translation")

# =================================================
# 1. Customer Purchasing Patterns
# =================================================
print("\n========== Customer Purchasing Patterns ==========")

spark.sql("""
SELECT
customer_id,
COUNT(order_id) AS total_orders
FROM orders
GROUP BY customer_id
ORDER BY total_orders DESC
LIMIT 10
""").show(truncate=False)

# =================================================
# 2. Top 10 Selling Products
# =================================================
print("\n========== Top 10 Selling Products ==========")

spark.sql("""
SELECT
product_id,
COUNT(*) AS total_sales
FROM items
GROUP BY product_id
ORDER BY total_sales DESC
LIMIT 10
""").show(truncate=False)

# =================================================
# 3. Category-wise Revenue
# =================================================
print("\n========== Category-wise Revenue ==========")

spark.sql("""
SELECT
t.product_category_name_english,
ROUND(SUM(i.price),2) AS revenue
FROM items i
JOIN products p
ON i.product_id=p.product_id
JOIN translation t
ON p.product_category_name=t.product_category_name
GROUP BY t.product_category_name_english
ORDER BY revenue DESC
LIMIT 15
""").show(truncate=False)

# =================================================
# 4. Top 5 Customers by Purchase Amount
# =================================================
print("\n========== Top 5 Customers ==========")

spark.sql("""
SELECT
o.customer_id,
ROUND(SUM(i.price),2) AS total_purchase
FROM orders o
JOIN items i
ON o.order_id=i.order_id
GROUP BY o.customer_id
ORDER BY total_purchase DESC
LIMIT 5
""").show(truncate=False)

# =================================================
# 5. Monthly Sales Trend
# =================================================
print("\n========== Monthly Sales Trend ==========")

spark.sql("""
SELECT
YEAR(order_purchase_timestamp) AS Year,
MONTH(order_purchase_timestamp) AS Month,
COUNT(order_id) AS Total_Orders
FROM orders
GROUP BY
YEAR(order_purchase_timestamp),
MONTH(order_purchase_timestamp)
ORDER BY Year, Month
""").show(50)

spark.stop()
