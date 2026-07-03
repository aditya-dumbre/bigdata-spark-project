from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum, when

# ------------------------------------------------
# Initialize Spark
# ------------------------------------------------
spark = SparkSession.builder \
    .appName("Olist ETL Pipeline") \
    .master("local[*]") \
    .getOrCreate()

# =================================================
# EXTRACT (Load multiple datasets)
# =================================================
orders = spark.read.csv("data/olist_orders_dataset.csv", header=True, inferSchema=True)

order_items = spark.read.csv("data/olist_order_items_dataset.csv", header=True, inferSchema=True)

products = spark.read.csv("data/olist_products_dataset.csv", header=True, inferSchema=True)

translation = spark.read.csv("data/product_category_name_translation.csv", header=True, inferSchema=True)

# =================================================
# TRANSFORM
# =================================================

# 1. Clean null values (basic cleaning)
orders_clean = orders.dropna(subset=["order_id", "customer_id"])
order_items_clean = order_items.dropna(subset=["order_id", "product_id", "price"])

# 2. Join Orders + Order Items
order_details = orders_clean.join(order_items_clean, "order_id")

# 3. Join Products
order_products = order_details.join(products, "product_id")

# 4. Join Category Translation
final_df = order_products.join(
    translation,
    order_products.product_category_name == translation.product_category_name,
    "left"
)

# 5. Select required columns
final_df = final_df.select(
    "order_id",
    "customer_id",
    "product_id",
    col("product_category_name_english").alias("category"),
    "price",
    "order_status",
    "order_purchase_timestamp"
)

# =================================================
# Sample Transformation Output
# =================================================
print("\n===== TRANSFORMED DATA SAMPLE =====")
final_df.show(10, truncate=False)

# =================================================
# ANALYTICAL TRANSFORMATIONS
# =================================================

# Total revenue by category
category_revenue = final_df.groupBy("category") \
    .agg(sum("price").alias("total_revenue")) \
    .orderBy(col("total_revenue").desc())

print("\n===== CATEGORY REVENUE =====")
category_revenue.show(10)

# =================================================
# LOAD (Save Output)
# =================================================

output_path = "output/etl_result"

final_df.write.mode("overwrite").csv(output_path, header=True)

print("\nETL Pipeline Completed Successfully!")
print("Output saved at:", output_path)

spark.stop()
