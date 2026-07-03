from pyspark.sql import SparkSession
from pyspark import StorageLevel

# ---------------------------------------
# Initialize Spark
# ---------------------------------------
spark = SparkSession.builder \
    .appName("Key-Value Operations and Persistence") \
    .master("local[*]") \
    .getOrCreate()

sc = spark.sparkContext

# ---------------------------------------
# Load Dataset as RDD
# ---------------------------------------
rdd = sc.textFile("data/olist_orders_dataset.csv")

# Remove header
header = rdd.first()
data = rdd.filter(lambda row: row != header)

# Split rows
records = data.map(lambda x: x.split(","))

# ---------------------------------------
# Create Key-Value Pair
# Key = order_status
# Value = 1
# ---------------------------------------
status_pair = records.map(lambda x: (x[2], 1))

print("\nSample Key-Value Pairs:")
print(status_pair.take(5))

# ---------------------------------------
# Shuffle Operation
# reduceByKey() performs a shuffle
# ---------------------------------------
status_count = status_pair.reduceByKey(lambda a, b: a + b)

print("\nOrder Status Count:")
for item in status_count.collect():
    print(item)

# ---------------------------------------
# Persist RDD
# ---------------------------------------
status_count.persist(StorageLevel.MEMORY_ONLY)

print("\nRDD Persistence Level:")
print(status_count.getStorageLevel())

# ---------------------------------------
# Reuse Persisted RDD
# ---------------------------------------
print("\nTotal Different Order Statuses:", status_count.count())

spark.stop()
