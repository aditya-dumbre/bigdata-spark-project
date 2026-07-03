from pyspark.sql import SparkSession

# ---------------------------------------
# Initialize Spark
# ---------------------------------------
spark = SparkSession.builder \
    .appName("RDD Customer Transaction Analysis") \
    .master("local[*]") \
    .getOrCreate()

sc = spark.sparkContext

# ---------------------------------------
# Load CSV as RDD
# ---------------------------------------
rdd = sc.textFile("data/olist_orders_dataset.csv")

# Display total records (including header)
print("Total Records (Including Header):", rdd.count())

# ---------------------------------------
# Remove Header
# ---------------------------------------
header = rdd.first()

data = rdd.filter(lambda row: row != header)

print("Total Transaction Records:", data.count())

# ---------------------------------------
# Split each row into columns
# ---------------------------------------
records = data.map(lambda x: x.split(","))

# ---------------------------------------
# Sample Records
# ---------------------------------------
print("\nSample Records")

for row in records.take(5):
    print(row)

# ---------------------------------------
# Transformation
# Extract Order Status
# ---------------------------------------
status_rdd = records.map(lambda x: x[2])

# ---------------------------------------
# Action
# Count Orders by Status
# ---------------------------------------
status_count = status_rdd.map(lambda x: (x,1)) \
                         .reduceByKey(lambda a,b:a+b)

print("\nOrder Status Count")

for item in status_count.collect():
    print(item)

# ---------------------------------------
# Filter Delivered Orders
# ---------------------------------------
delivered = records.filter(lambda x: x[2] == "delivered")

print("\nDelivered Orders:", delivered.count())

spark.stop()
