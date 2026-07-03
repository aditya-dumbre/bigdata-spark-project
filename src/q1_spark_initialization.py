from pyspark.sql import SparkSession

# Initialize Spark Session
spark = SparkSession.builder \
    .appName("Olist Customer Transaction Analysis") \
    .master("local[*]") \
    .getOrCreate()

# Get Spark Context
sc = spark.sparkContext

print("=" * 60)
print("Spark Session Initialized Successfully")
print("Application Name :", sc.appName)
print("Spark Version    :", spark.version)
print("Master           :", sc.master)
print("=" * 60)

# Load Orders Dataset
orders_df = spark.read.csv(
    "data/olist_orders_dataset.csv",
    header=True,
    inferSchema=True
)

print("\n===== Dataset Schema =====")
orders_df.printSchema()

print("\n===== Sample Records =====")
orders_df.show(10, truncate=False)

print("\nTotal Records:", orders_df.count())

spark.stop()
