# Final Project Documentation: Olist Big Data Spark Project

This document provides a comprehensive overview of the design, implementation, and deployment of the **Olist Big Data Analytics & Machine Learning Pipeline**. The project leverages Apache Spark (PySpark) to run scalable data processing, exploratory data analysis (EDA), ETL pipelines, and predictive modeling on the Olist Brazilian E-Commerce dataset.

---

## 1. Project Architecture & Design System

The system is designed with scalability, reproducibility, and automation at its core. It integrates distributed big data processing with DevOps best practices:

```
+-----------------------------------------------------------------------------------+
|                                 DEVELOPER WORKSPACE                               |
|  +------------------+   +------------------+   +-------------------------------+  |
|  |   PySpark RDD    |   | PySpark SQL/DF   |   | PySpark MLlib                 |  |
|  | (Low-level APIs) |   | (Structured APIs)|   | (Logistic Regression Classifier|  |
|  +------------------+   +------------------+   +-------------------------------+  |
+------------------------------------------+----------------------------------------+
                                           |
                                   [Docker Build]
                                           v
+-----------------------------------------------------------------------------------+
|                                   DOCKER IMAGE                                    |
|   +---------------------------------------------------------------------------+   |
|   | - Base: Python 3.10-bookworm                                              |   |
|   | - Runtime: OpenJDK 17 (Java)                                              |   |
|   | - Libraries: PySpark, Pandas, NumPy                                       |   |
|   +---------------------------------------------------------------------------+   |
+------------------------------------------+----------------------------------------+
                                           |
                                 [Jenkins CI/CD Push]
                                           v
+-----------------------------------------------------------------------------------+
|                              DEPLOYMENT (KUBERNETES)                              |
|   +----------------------------+             +--------------------------------+   |
|   |  Deployment: 1 Replica     |             |  Service: NodePort             |   |
|   |  Container Port: 8080      | <=========> |  NodePort: 30007 / Port: 80    |   |
|   +----------------------------+             +--------------------------------+   |
+-----------------------------------------------------------------------------------+
```

---

## 2. Dataset Overview

The pipeline processes four datasets located in the `data/` directory:

1. **`olist_orders_dataset.csv`**: Contains metadata about each purchase (Order ID, Customer ID, Order Status, Timestamp).
2. **`olist_order_items_dataset.csv`**: Details individual items within each order (Product ID, Seller ID, Price, Freight Value).
3. **`olist_products_dataset.csv`**: Provides structural attributes of products (Product ID, Category Name).
4. **`product_category_name_translation.csv`**: Maps Portuguese product category names to English.

---

## 3. Step-by-Step Codebase Walkthrough

The project is structured sequentially, illustrating the evolution of Spark features from low-level RDDs to high-level DataFrames, SQL views, and MLlib models.

### Q1: Spark Session Initialization (`src/q1_spark_initialization.ipynb`)
- **Objective:** Establish a stable Spark Session.
- **Key Concepts:** Initializes `SparkSession` with a local master cluster (`local[*]`) to leverage all CPU cores, loads the orders dataset, prints the schema, and returns total record counts.

### Q2: RDD Implementation (`src/q2_rdd_implementation.ipynb`)
- **Objective:** Process data using low-level Resilient Distributed Datasets (RDDs).
- **Key Concepts:** Loads CSV files as unstructured text, manually filters headers, splits rows using map functions, filters for "delivered" orders, and executes a MapReduce word-count pattern (`map` and `reduceByKey`) to aggregate orders by status.

### Q3: Key-Value Persistence (`src/q3_keyvalue_persistence.ipynb`)
- **Objective:** Optimize memory usage and investigate shuffles.
- **Key Concepts:** Explores key-value pair creation, performs a shuffle operation with `reduceByKey()`, and uses `.persist(StorageLevel.MEMORY_ONLY)` to cache data in RAM. This prevents Spark from re-evaluating the transformation DAG in subsequent actions.

### Q4: DataFrame Operations (`src/q4_dataframe_operations.ipynb`)
- **Objective:** Introduce high-level structured DataFrames.
- **Key Concepts:** Replicates the operations of Q2/Q3 using optimized DataFrame APIs. Applies select projections, filters (`where`), grouping (`groupBy`), and aggregate functions (`count`), benefiting from Spark’s Catalyst Optimizer.

### Q5: EDA using Spark SQL (`src/q5_eda_spark_sql.ipynb`)
- **Objective:** Perform rich analytics using declarative SQL.
- **Key Concepts:** Registers DataFrames as SQL Temporary Views. Runs advanced query joins to extract:
  - Top 10 selling products.
  - Category-wise total revenue (joined with translation mapping).
  - Top 5 customer spenders.
  - Monthly transaction sales trends.

### Q6: End-to-End ETL Pipeline (`src/q6_etl_pipeline.ipynb`)
- **Objective:** Implement a production-grade Extract-Transform-Load (ETL) pipeline.
- **Key Concepts:**
  - **Extract:** Reads orders, items, products, and translation datasets.
  - **Transform:** Performs multi-dataset joins, drops invalid records, translates category names, and aggregates revenue by category.
  - **Load:** Overwrites and saves the clean partitioned results as a CSV in `output/etl_result`.

### Q7: Machine Learning Model (`src/q7_ml_model.ipynb`)
- **Objective:** Build a classifier to identify high-value customer segments.
- **Key Concepts:** Calculates total spending per customer, tags high-value segments (> 500 BRL), converts features using `VectorAssembler`, trains a `LogisticRegression` binary classifier on a 70% split, and evaluates accuracy (AUC score) on the remaining 30%.

---

## 4. Deployment & Containerization

### Docker Container (`Dockerfile`)
The application is fully containerized using a custom Debian-based image (`python:3.10-bookworm`) to ensure standard dependencies:
- **Java Platform:** OpenJDK 17 JDK is installed (mandatory JVM requirement for Spark execution).
- **Python libraries:** Spark dependencies (`pyspark`, `pandas`, `numpy`, `nbconvert`, `ipykernel`) are pre-installed.
- **Structure:** Automatically copies code source files to the `/app` folder.

### Kubernetes Manifests (`deployment.yaml` & `service.yaml`)
- **Pod Deployment:** Deploys a replica running the containerized Spark application.
- **Networking Service:** Provisions a `NodePort` service exposing target container port `8080` to host port `30007`, allowing local browser or API access.

---

## 5. CI/CD Pipeline (Jenkins)

The pipeline is managed via a declarative `Jenkinsfile` executing the following automated phases:

1. **Checkout:** Clones the code from Git.
2. **Code Quality (Linting):** Uses a temporary Python docker agent to run `nbconvert` and `flake8` lints across the codebase.
3. **Build:** Compiles the custom Docker image.
4. **Verification:** Executes verification tests (initialization and DataFrame jobs) inside the built image using `nbconvert` to check Spark compliance.
5. **Security Scan:** Analyzes image layers using `Trivy` to look for high/critical security CVE vulnerabilities.
6. **Publish & Deploy:** Tags the image, pushes it to the enterprise registry, updates the Kubernetes manifest with the build number, and rolls out the deployment update via `kubectl`.

---

## 6. How to Run the Project

### Local Setup
Ensure Python 3.10+ and Java 17 are installed.
```bash
# Create Virtual Environment
python -m venv venv
source venv/bin/activate  # On Windows: venv\Scripts\activate

# Install dependencies
pip install pyspark pandas numpy nbconvert ipykernel

# Run the modules
jupyter nbconvert --to notebook --execute src/q1_spark_initialization.ipynb
jupyter nbconvert --to notebook --execute src/q6_etl_pipeline.ipynb
jupyter nbconvert --to notebook --execute src/q7_ml_model.ipynb
```

### Interactive Jupyter Notebook
For interactive step-by-step execution, all source scripts have been merged into a single consolidated notebook:
- **Notebook Path:** `notebooks/olist_spark_analytics.ipynb`
To run the notebook:
```bash
# Install Jupyter
pip install jupyter

# Launch Jupyter Notebook
jupyter notebook
```
Then navigate to and open `notebooks/olist_spark_analytics.ipynb` in the browser interface.


### Docker Execution
```bash
# Build the image
docker build -t spark-bigdata-project:latest .

# Run Spark initialization in container
docker run --rm spark-bigdata-project:latest jupyter nbconvert --to notebook --execute src/q1_spark_initialization.ipynb
```

### Kubernetes Deploy
```bash
# Apply deployments
kubectl apply -f deployment.yaml
kubectl apply -f service.yaml

# Verify Service Access
kubectl get service spark-app-service
```
