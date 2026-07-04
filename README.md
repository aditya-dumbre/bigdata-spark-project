# Olist Big Data Analytics & Machine Learning Pipeline

[![Apache Spark](https://img.shields.io/badge/Apache,_Spark-2E8B57?style=flat&logo=apachespark&logoColor=white)](https://spark.apache.org/)
[![Python](https://img.shields.io/badge/Python-3.10-blue.svg?logo=python&logoColor=white)](https://python.org/)
[![Docker](https://img.shields.io/badge/Docker-Enabled-blue.svg?logo=docker&logoColor=white)](https://www.docker.com/)
[![Kubernetes](https://img.shields.io/badge/Kubernetes-Compatible-blue?logo=kubernetes&logoColor=white)](https://kubernetes.io/)
[![CI/CD](https://img.shields.io/badge/CI%2FCD-Jenkinsfile-orange?logo=jenkins&logoColor=white)](Jenkinsfile)

An end-to-end Big Data processing, analytics, and machine learning pipeline built with **Apache Spark (PySpark)**, leveraging the Olist Brazilian E-Commerce dataset. It details the process from raw RDD operations to advanced DataFrame manipulations, Spark SQL queries, ETL pipeline consolidation, Dockerization, and a fully automated Jenkins CI/CD deployment pipeline to Kubernetes.

---

## 📂 Project Structure

```
├── .git
├── data/                                 # Raw CSV datasets
│   ├── olist_orders_dataset.csv
│   ├── olist_order_items_dataset.csv
│   ├── olist_products_dataset.csv
│   └── product_category_name_translation.csv
├── docs/                                 # Detailed documentation
│   ├── final_project_documentation.md    # Comprehensive system guide
│   └── model_evaluation_report.md        # ML performance analysis
├── notebooks/                            # Interactive Jupyter Notebooks
│   └── olist_spark_analytics.ipynb       # Combined notebook containing all q1-q7 sections
├── src/                                  # Source Jupyter Notebooks
│   ├── q1_spark_initialization.ipynb     # Spark session initialization
│   ├── q2_rdd_implementation.ipynb       # Low-level RDD transformations & actions
│   ├── q3_keyvalue_persistence.ipynb     # Key-Value RDD operations & persistence
│   ├── q4_dataframe_operations.ipynb     # DataFrame API selections, filters & groups
│   ├── q5_eda_spark_sql.ipynb            # Exploratory Data Analysis using SQL views
│   ├── q6_etl_pipeline.ipynb             # End-to-End ETL pipeline saving to CSV
│   └── q7_ml_model.ipynb                 # PySpark Logistic Regression classification
├── Dockerfile                            # Docker container config
├── deployment.yaml                       # Kubernetes Pod Deployment manifest
├── service.yaml                          # Kubernetes NodePort Service manifest
├── Jenkinsfile                           # Jenkins Declarative CI/CD pipeline script
└── README.md                             # Main overview
```

---

## ⚡ Quick Start

### 1. Prerequisites
Ensure you have Python 3.10+ and Java 17 (OpenJDK) installed on your system.

### 2. Local Setup
```bash
# Clone the repository
git clone https://github.com/yourusername/BigDataAnalytics.git
cd BigDataAnalytics

# Create and activate virtual environment
python -m venv venv
source venv/bin/activate  # On Windows: .\venv\Scripts\activate

# Install dependencies
pip install pyspark pandas numpy nbconvert ipykernel
```

### 3. Running PySpark Notebooks
```bash
# Run notebooks from terminal using nbconvert
jupyter nbconvert --to notebook --execute src/q1_spark_initialization.ipynb
jupyter nbconvert --to notebook --execute src/q6_etl_pipeline.ipynb
jupyter nbconvert --to notebook --execute src/q7_ml_model.ipynb
```

---

## 🐳 Docker & Kubernetes Deployment

You can run the entire pipeline inside a self-contained Docker image:

```bash
# Build the Docker image
docker build -t spark-bigdata-project:latest .

# Run a Spark notebook inside the container
docker run --rm spark-bigdata-project:latest jupyter nbconvert --to notebook --execute src/q6_etl_pipeline.ipynb
```

To deploy the service to your Kubernetes cluster:
```bash
kubectl apply -f deployment.yaml
kubectl apply -f service.yaml
```
The application service will be accessible via host port `30007`.

---

## 🛠️ CI/CD Pipeline

The project includes a declarative `Jenkinsfile` that defines a full software delivery lifecycle:
1. **Code Validation:** Runs `flake8` to lint source code.
2. **Build Stage:** Compiles the runtime environment into a Docker image.
3. **Verification Stage:** Tests the PySpark jobs inside the container environment.
4. **Security Scan:** Performs high-severity vulnerability checking with `Trivy`.
5. **Registry Deployment:** Publishes the secure build to Docker Registry.
6. **Kubernetes Rollout:** Performs a zero-downtime rolling update via `kubectl`.

---

## 📖 Project Documentation & Reports

For a detailed deep-dive into each module and the model's analytical results, refer to the following documents:
- 📘 **[Final Project Documentation](docs/final_project_documentation.md):** Architectural design, step-by-step codebase walkthroughs, execution guides, and system blueprints.
- 📊 **[Model Evaluation Report](docs/model_evaluation_report.md):** In-depth analysis of the Machine Learning model's metrics (AUC, parameters), feature engineering, target leakage investigations, and production improvements.
