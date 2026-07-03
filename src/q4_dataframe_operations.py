from pyspark.sql import SparkSession
from pyspark.sql.functions import count

# ---------------------------------------
# Initialize Spark Session
# ---------------------------------------
spark = SparkSession.builder \
    .appName("Spark DataFrame Operations") \
    .master("local[*]") \
    .getOrCreate()

# ---------------------------------------
# Load Dataset
# ---------------------------------------
orders_df = spark.read.csv(
    "data/olist_orders_dataset.csv",
    header=True,
    inferSchema=True
)

print("="*60)
print("DATASET SCHEMA")
print("="*60)

orders_df.printSchema()

# ---------------------------------------
# Selection
# ---------------------------------------
print("\n===== Selection Operation =====")

orders_df.select(
    "order_id",
    "customer_id",
    "order_status"
).show(10, truncate=False)

# ---------------------------------------
# Filtering
# ---------------------------------------
print("\n===== Delivered Orders =====")

delivered_df = orders_df.filter(
    orders_df.order_status == "delivered"
)

delivered_df.show(10, truncate=False)

print("Total Delivered Orders :", delivered_df.count())

# ---------------------------------------
# Grouping
# ---------------------------------------
print("\n===== Group By Order Status =====")

group_df = orders_df.groupBy("order_status")

# ---------------------------------------
# Aggregation
# ---------------------------------------
result = group_df.agg(
    count("order_id").alias("Total_Orders")
)

result.show()

spark.stop()
