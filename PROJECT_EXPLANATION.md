# Olist Big Data Spark Project: Comprehensive Guide & Explanation

Welcome to the definitive explanation guide for the **Olist Big Data Analytics & Machine Learning Pipeline**. This document serves as a complete reference for developers and operators to understand the project's codebase, data transformations, environment configurations, and command-line interfaces.

---

## 1. Project System Architecture

The project represents a complete, production-ready pipeline that spans from low-level RDD processing to structured SQL analytics, machine learning model building, containerized execution, Kubernetes deployment, and automated CI/CD.

```mermaid
flowchart TD
    subgraph Raw Data Layer [1. Raw Data Layer]
        A[(data/olist_orders_dataset.csv)]
        B[(data/olist_order_items_dataset.csv)]
        C[(data/olist_products_dataset.csv)]
        D[(data/product_category_name_translation.csv)]
    end

    subgraph Spark Analytics & ML [2. Spark Processing Pipeline]
        Q1[Q1: Spark Session Initialization]
        Q2[Q2: Low-Level RDD Transformations]
        Q3[Q3: Key-Value RDD & Persistence]
        Q4[Q4: High-Level DataFrame API]
        Q5[Q5: Spark SQL & Analytical Views]
        Q6[Q6: Production ETL Pipeline]
        Q7[Q7: MLlib Logistic Regression Classifier]

        A --> Q1 & Q2 & Q3 & Q4 & Q5 & Q6 & Q7
        B --> Q5 & Q6 & Q7
        C --> Q5 & Q6
        D --> Q5 & Q6
    end

    subgraph Output Layer [3. Target Datastore]
        OUT[(output/etl_result/)]
        Q6 --> OUT
    end

    subgraph Infrastructure & Deployment [4. DevOps Pipeline]
        DF[Dockerfile]
        JK[Jenkinsfile]
        K8S[Kubernetes: deployment.yaml / service.yaml]

        Q1 & Q4 & Q6 --> |Verification Tests| JK
        DF --> |Builds Container Image| JK
        JK --> |Deploys Pods| K8S
    end
```

---

## 2. Directory & File Reference

Below is a detailed map of all files and folders residing in this project workspace:

| Path | File / Folder Type | Purpose / Role in the Project |
| :--- | :--- | :--- |
| **`data/`** | Directory | Contains the raw CSV datasets from the Olist Brazilian E-Commerce dataset. |
| ├── `olist_orders_dataset.csv` | CSV Dataset | Order metadata including order status, customer keys, and event timestamps. |
| ├── `olist_order_items_dataset.csv` | CSV Dataset | Line-item details per order, including product keys, price, and freight. |
| ├── `olist_products_dataset.csv` | CSV Dataset | Product metadata linking products to Portuguese category names. |
| └── `product_category_name_translation.csv` | CSV Dataset | Maps Portuguese product category names to English translations. |
| **`docs/`** | Directory | Contains comprehensive project specifications and analytical reports. |
| ├── `final_project_documentation.md` | Markdown File | Overall system documentation, architectural overview, and guide. |
| └── `model_evaluation_report.md` | Markdown File | Evaluation metrics, target leakage analysis, and enhancements for Q7 ML. |
| **`notebooks/`** | Directory | Interactive Jupyter notebooks for local exploration. |
| └── `olist_spark_analytics.ipynb` | Jupyter Notebook | The master notebook containing all Q1–Q7 sections merged in one file. |
| **`src/`** | Directory | Source files broken down by logical progression (Q1 to Q7). |
| ├── `q1_spark_initialization.ipynb` | Jupyter Notebook | Stage 1: PySpark session builder configuration. |
| ├── `q2_rdd_implementation.ipynb` | Jupyter Notebook | Stage 2: Basic RDD operations, split maps, status counts. |
| ├── `q3_keyvalue_persistence.ipynb` | Jupyter Notebook | Stage 3: Key-Value RDD operations, shuffles, and cache/persist settings. |
| ├── `q4_dataframe_operations.ipynb` | Jupyter Notebook | Stage 4: Transition to structured DataFrames (Select, Filter, Group). |
| ├── `q5_eda_spark_sql.ipynb` | Jupyter Notebook | Stage 5: Temporary views and analytical SQL queries. |
| ├── `q6_etl_pipeline.ipynb` | Jupyter Notebook | Stage 6: Modular ETL (Extract, Transform, Load) outputting CSVs. |
| └── `q7_ml_model.ipynb` | Jupyter Notebook | Stage 7: MLlib Logistic Regression to predict high-value customers. |
| **`Dockerfile`** | Config File | Configures the Docker image, pre-installing Java 17, PySpark, and libraries. |
| **`deployment.yaml`** | Kubernetes Manifest| Provisions the PySpark deployment pod/replica to run the application. |
| **`service.yaml`** | Kubernetes Manifest| Defines the NodePort service exposing the container port 8080 to host 30007. |
| **`Jenkinsfile`** | CI/CD Config | Declarative pipeline script automating lints, builds, tests, and K8s rollouts. |
| **`README.md`** | Markdown File | High-level repository readme containing setup and deploy quickstart instructions. |

---

## 3. Code Walkthrough & Spark Concepts (Q1 - Q7)

Here, we break down the logical tasks performed in each source notebook, detailing the exact PySpark APIs used.

### 🔹 Q1: Spark Session Initialization
* **Notebook:** `src/q1_spark_initialization.ipynb`
* **Objective:** Configure and instantiate the gateway driver class (`SparkSession`) to connect to a Spark Cluster.
* **Core Code:**
  ```python
  from pyspark.sql import SparkSession

  spark = SparkSession.builder \
      .appName("Olist Customer Transaction Analysis") \
      .master("local[*]") \
      .getOrCreate()
  ```
* **Explanation:** 
  - `SparkSession.builder` is the entry point for Spark SQL and DataFrame functions.
  - `.master("local[*]")` instructs Spark to run locally and spawn as many worker threads as there are CPU cores on the host machine.
  - `.getOrCreate()` checks if a Session is already running; if so, it reuses it, preventing multiple active driver exceptions.
  - Finally, `spark.read.csv(..., header=True, inferSchema=True)` reads the file, parses columns, and automatically maps data types (e.g., Integer, String).

---

### 🔹 Q2: RDD Implementation
* **Notebook:** `src/q2_rdd_implementation.ipynb`
* **Objective:** Learn raw, low-level data transformation techniques using Resilient Distributed Datasets (RDDs).
* **Core Code:**
  ```python
  # Load text file as RDD (each line is a string element)
  rdd = sc.textFile("data/olist_orders_dataset.csv")

  # Filter out header
  header = rdd.first()
  data = rdd.filter(lambda row: row != header)

  # Map string lines to list columns
  records = data.map(lambda x: x.split(","))

  # Aggregate status using a MapReduce word-count pattern
  status_count = records.map(lambda x: (x[2], 1)) \
                        .reduceByKey(lambda a, b: a + b)
  ```
* **Explanation:**
  - `sc.textFile(...)` reads raw text lines.
  - `rdd.filter(...)` applies a boolean lambda function to discard header lines.
  - `map(lambda x: x.split(","))` splits each string line by comma into a Python list.
  - `status_rdd.map(lambda x: (x, 1)).reduceByKey(lambda a,b: a+b)` creates key-value pairs (tuples) of `(status, 1)` and uses `reduceByKey` to aggregate occurrences. This is a classic MapReduce operation that performs a shuffle across partitions.

---

### 🔹 Q3: Key-Value Operations & Persistence
* **Notebook:** `src/q3_keyvalue_persistence.ipynb`
* **Objective:** Study data caching mechanisms to optimize query execution plans.
* **Core Code:**
  ```python
  from pyspark import StorageLevel

  status_pair = records.map(lambda x: (x[2], 1))
  status_count = status_pair.reduceByKey(lambda a, b: a + b)

  # Cache in memory
  status_count.persist(StorageLevel.MEMORY_ONLY)
  ```
* **Explanation:**
  - In Spark, transformation operations are lazily evaluated (they build a Directed Acyclic Graph - DAG). The actual work is only done when an **Action** (like `collect()`, `count()`, or `take()`) is called.
  - If a RDD is referenced multiple times, Spark will re-run the entire DAG from scratch.
  - `.persist(StorageLevel.MEMORY_ONLY)` caches the computed partition states of `status_count` directly in RAM. Subsequent actions on this RDD bypass original splits/map evaluations, reducing execution times significantly.

---

### 🔹 Q4: Spark DataFrame Operations
* **Notebook:** `src/q4_dataframe_operations.ipynb`
* **Objective:** Implement structured querying using high-level DataFrames, benefiting from the Catalyst Optimizer.
* **Core Code:**
  ```python
  from pyspark.sql.functions import count

  # Load structured DataFrame
  orders_df = spark.read.csv("data/olist_orders_dataset.csv", header=True, inferSchema=True)

  # Projections, Filters and Aggregations
  orders_df.select("order_id", "customer_id", "order_status").show(10)
  delivered_df = orders_df.filter(orders_df.order_status == "delivered")
  
  result = orders_df.groupBy("order_status").agg(count("order_id").alias("Total_Orders"))
  ```
* **Explanation:**
  - This replicates RDD logic but utilizes DataFrames which have columns and schemas.
  - Spark optimizers translate this query into highly efficient physical execution plans, avoiding raw Python lambda overhead by using optimized JVM runtime code.

---

### 🔹 Q5: EDA using Spark SQL
* **Notebook:** `src/q5_eda_spark_sql.ipynb`
* **Objective:** Execute declarative ANSI SQL queries over datasets.
* **Core Code:**
  ```python
  # Register temporary views
  orders.createOrReplaceTempView("orders")
  items.createOrReplaceTempView("items")
  products.createOrReplaceTempView("products")
  translation.createOrReplaceTempView("translation")

  # Join tables and calculate revenue per category
  spark.sql("""
      SELECT t.product_category_name_english, ROUND(SUM(i.price), 2) AS revenue
      FROM items i
      JOIN products p ON i.product_id = p.product_id
      JOIN translation t ON p.product_category_name = t.product_category_name
      GROUP BY t.product_category_name_english
      ORDER BY revenue DESC
      LIMIT 15
  """).show()
  ```
* **Explanation:**
  - `createOrReplaceTempView("view_name")` binds a Spark DataFrame to a local SQL engine view, allowing standard SQL syntax.
  - Features multi-table joins, numerical rounding (`ROUND`), grouping (`GROUP BY`), and ordering (`ORDER BY`) to analyze product revenue, customer purchasing patterns, and sales trends.

---

### 🔹 Q6: End-to-End ETL Pipeline
* **Notebook:** `src/q6_etl_pipeline.ipynb`
* **Objective:** Establish a consolidated pipeline that extracts multiple files, joins & cleans them, and writes the output.
* **Core Code:**
  ```python
  from pyspark.sql.functions import col, sum

  # 1. EXTRACT
  orders = spark.read.csv("data/olist_orders_dataset.csv", header=True, inferSchema=True)
  items = spark.read.csv("data/olist_order_items_dataset.csv", header=True, inferSchema=True)

  # 2. TRANSFORM
  orders_clean = orders.dropna(subset=["order_id", "customer_id"])
  order_details = orders_clean.join(items, "order_id")
  # (Additional joins with products & translations)

  # 3. LOAD
  final_df.write.mode("overwrite").csv("output/etl_result", header=True)
  ```
* **Explanation:**
  - **Extract:** Programmatically reads input CSV records into DataFrames.
  - **Transform:** Resolves missing attributes via `.dropna()`, performs schema projections (`col()`), renaming (`.alias()`), and joins.
  - **Load:** Overwrites the directory `output/etl_result` with the cleaned, formatted dataset. Note that Spark writes output as a folder containing partitioned part files (e.g. `part-00000-*.csv`) to parallelize disk I/O.

---

### 🔹 Q7: Machine Learning Model
* **Notebook:** `src/q7_ml_model.ipynb`
* **Objective:** Build a predictive classification model using Spark's machine learning library (MLlib).
* **Core Code:**
  ```python
  from pyspark.ml.feature import VectorAssembler
  from pyspark.ml.classification import LogisticRegression
  from pyspark.ml.evaluation import BinaryClassificationEvaluator

  # Label creation
  customer_df = data.groupBy("customer_id").agg(sum("price").alias("total_spent"))
  customer_df = customer_df.withColumn("label", when(col("total_spent") > 500, 1).otherwise(0))

  # Feature Vector Assembler
  assembler = VectorAssembler(inputCols=["total_spent"], outputCol="features")
  final_data = assembler.transform(customer_df).select("features", "label")

  # Split & Train
  train_data, test_data = final_data.randomSplit([0.7, 0.3], seed=42)
  lr = LogisticRegression(featuresCol="features", labelCol="label")
  model = lr.fit(train_data)

  # Evaluate
  predictions = model.transform(test_data)
  evaluator = BinaryClassificationEvaluator()
  auc = evaluator.evaluate(predictions)
  ```
* **Explanation:**
  - Spark MLlib requires features to be encapsulated within a single Vector column. `VectorAssembler` consolidates input columns into a single `features` dense vector.
  - `LogisticRegression` fits coefficients to map `features` to a target binary probability.
  - The model outputs an Area Under ROC (AUC) score of `1.0`.

> [!WARNING]
> **Target Leakage Alert (Q7 ML Model):**
> 
> The AUC score is a perfect `1.0` because the target label `label` is a deterministic function of the single input feature `total_spent` (`total_spent > 500`). 
> 
> In a production model, you should eliminate target leakage by predicting *future* high-value status using *historical* behaviors (such as Recency, Frequency, and Monetary (RFM) history from preceding months).

---

## 4. Infrastructure & DevOps Blueprint

This section breaks down the configuration files that automate the execution and deployment of this Spark codebase.

### 🐋 `Dockerfile`
The Docker environment provides a reliable Debian runtime with all dependencies preinstalled:
- **Base Image:** `python:3.10-bookworm` (a stable, lightweight Linux build).
- **Java Setup:** PySpark runs on top of the JVM. Thus, the container runs `apt-get update && apt-get install -y openjdk-17-jdk` to load Java Development Kit 17, setting environment variable:
  `ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64`.
- **Python Libraries:** Runs `pip install pyspark pandas numpy nbconvert ipykernel` to allow executing notebooks in a headless, non-interactive shell.
- **App directory:** Copies all project files to `/app` inside the image container.

### ⛵ Kubernetes manifests (`deployment.yaml` & `service.yaml`)
- **`deployment.yaml`:** Spawns `1` replica of a Pod running the `spark-bigdata-project:latest` image container. The container exposes port `8080`.
- **`service.yaml`:** Provisions a load-balancing service of type `NodePort`. It routes inbound TCP requests on port `80` (or host port `30007`) to target port `8080` in the application pod, enabling access within the cluster network.

### ⚙️ CI/CD Pipeline (`Jenkinsfile`)
The declarative pipeline guides code changes through a multi-stage validation suite:

```
[Git Commit]
      │
      ▼
┌──────────────┐
│  Checkout    │  <-- Clones repository
└──────┬───────┘
       │
      ▼
┌──────────────┐
│  Lint Code   │  <-- Converts notebooks to .py & runs flake8
└──────┬───────┘
       │
      ▼
┌──────────────┐
│ Build Image  │  <-- Builds docker image (spark-bigdata-project)
└──────┬───────┘
       │
      ▼
┌──────────────┐
│ Verification │  <-- Executes q1 & q4 notebooks inside container
└──────┬───────┘
       │
      ▼
┌──────────────┐
│ Security Scan│  <-- Checks image with Trivy scanner for CVEs
└──────┬───────┘
       │
      ▼
┌──────────────┐
│ Publish &    │  <-- Pushes to Docker Registry & deploys to
│ Deploy Main  │      Kubernetes via kubectl (when branch is 'main')
└──────────────┘
```

---

## 5. Command Reference Sheet

Below is a complete reference of the terminal commands used to setup, execute, test, and deploy this project.

### 🖥️ Local Environment Commands
Run these commands in your shell to build and run the code locally:

```powershell
# 1. Create a virtual environment
python -m venv venv

# 2. Activate the virtual environment
# Windows PowerShell:
.\venv\Scripts\Activate.ps1
# Linux / macOS:
source venv/bin/activate

# 3. Install required Spark dependencies
pip install pyspark pandas numpy nbconvert ipykernel

# 4. Convert and execute a source notebook via CLI
jupyter nbconvert --to notebook --execute src/q1_spark_initialization.ipynb
jupyter nbconvert --to notebook --execute src/q6_etl_pipeline.ipynb
jupyter nbconvert --to notebook --execute src/q7_ml_model.ipynb
```

### 🐳 Docker Management Commands
Use these commands to build and run execution containers:

```bash
# 1. Build the Docker Image
docker build -t spark-bigdata-project:latest .

# 2. Run Spark Initialization inside the container
docker run --rm spark-bigdata-project:latest jupyter nbconvert --to notebook --execute src/q1_spark_initialization.ipynb

# 3. Run the ETL Pipeline inside the container
docker run --rm spark-bigdata-project:latest jupyter nbconvert --to notebook --execute src/q6_etl_pipeline.ipynb
```

### ⛵ Kubernetes Operations
To launch the Spark application pods in your local or remote Kubernetes clusters:

```bash
# 1. Apply Kubernetes deployment and service manifests
kubectl apply -f deployment.yaml
kubectl apply -f service.yaml

# 2. Monitor deployment pod statuses
kubectl get pods -w

# 3. Inspect Service configurations and NodePort port maps
kubectl get service spark-app-service

# 4. View logs of a running container instance
kubectl logs deployment/spark-app-deployment
```

### 📝 Code Quality & Linting
These commands are used during the Jenkins CI pipeline to test style requirements:

```bash
# 1. Convert notebook files to standard .py scripts
jupyter nbconvert --to script src/*.ipynb

# 2. Perform flake8 styling assessment (excluding venv configs)
flake8 src/ --max-line-length=120 --exclude=venv

# 3. Scan build images for security flaws
trivy image --severity HIGH,CRITICAL spark-bigdata-project:latest
```

---

*This guide provides a comprehensive overview of the code, structure, and execution steps for the Olist Spark Project.*
