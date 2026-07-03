from pyspark.sql import SparkSession
from pyspark.sql.functions import sum, col, when
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.evaluation import BinaryClassificationEvaluator

# ------------------------------------------------
# Initialize Spark
# ------------------------------------------------
spark = SparkSession.builder \
    .appName("Customer Purchase Prediction") \
    .master("local[*]") \
    .getOrCreate()

# ------------------------------------------------
# Load datasets
# ------------------------------------------------
orders = spark.read.csv("data/olist_orders_dataset.csv", header=True, inferSchema=True)
items = spark.read.csv("data/olist_order_items_dataset.csv", header=True, inferSchema=True)

# ------------------------------------------------
# Join datasets
# ------------------------------------------------
data = orders.join(items, "order_id")

# ------------------------------------------------
# Feature Engineering
# ------------------------------------------------

# Total spend per customer
customer_df = data.groupBy("customer_id") \
    .agg(sum("price").alias("total_spent"))

# Label creation:
# High value customer = 1 if spending > 500 else 0
customer_df = customer_df.withColumn(
    "label",
    when(col("total_spent") > 500, 1).otherwise(0)
)

print("\n===== Sample Data =====")
customer_df.show(10)

# ------------------------------------------------
# Feature Vector
# ------------------------------------------------
assembler = VectorAssembler(
    inputCols=["total_spent"],
    outputCol="features"
)

final_data = assembler.transform(customer_df).select("features", "label")

# ------------------------------------------------
# Train/Test Split
# ------------------------------------------------
train_data, test_data = final_data.randomSplit([0.7, 0.3], seed=42)

# ------------------------------------------------
# Model Training (Logistic Regression)
# ------------------------------------------------
lr = LogisticRegression(featuresCol="features", labelCol="label")

model = lr.fit(train_data)

# ------------------------------------------------
# Predictions
# ------------------------------------------------
predictions = model.transform(test_data)

print("\n===== Predictions =====")
predictions.select("features", "label", "prediction").show(10)

# ------------------------------------------------
# Evaluation
# ------------------------------------------------
evaluator = BinaryClassificationEvaluator()

accuracy = evaluator.evaluate(predictions)

print("\n===== Model Performance =====")
print("AUC Score:", accuracy)

spark.stop()
