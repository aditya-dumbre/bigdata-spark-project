# Model Evaluation Report: Customer Purchase Prediction

This report evaluates the performance, methodology, and business utility of the Machine Learning classification model implemented in the `src/q7_ml_model.ipynb` notebook. The model utilizes PySpark's MLlib library to predict high-value customers based on transaction history from the Olist Brazilian E-Commerce dataset.

---

## 1. Executive Summary

The objective of the model is to classify customers into two groups: **High-Value Customers** (spending > 500 BRL) and **Standard Customers** (spending ≤ 500 BRL). By identifying high-value customers, the Olist marketing and customer relations teams can target them with premium loyalty programs, tailored discounts, and VIP retention campaigns.

Using **Logistic Regression** on customer spend features, the model is trained on a 70% split of the dataset and evaluated on the remaining 30%. The evaluation yields a near-perfect **Area Under the ROC Curve (AUC) of 1.0**, which is analyzed below along with structural recommendations for production deployment.

---

## 2. Problem Definition & Objectives

- **Classification Task:** Binary Classification
- **Target Variable (Label):** 
  - `1` (High-Value Customer): Total spending per customer > 500 BRL
  - `0` (Standard Customer): Total spending per customer ≤ 500 BRL
- **Predictor Feature:** `total_spent` (assembled into a dense vector `features`)

---

## 3. Data Processing & Pipeline Architecture

The end-to-end data pipeline is constructed using PySpark to handle the distributed dataset:

```
[olist_orders_dataset.csv] ----+
                               |--> [Join on order_id] --> [groupBy customer_id] --> [sum price as total_spent]
[olist_order_items_dataset.csv]-+
                                                                                       |
[BinaryClassificationEvaluator] <-- [Logistic Regression] <-- [Train/Test Split] <-- [Binarize label & VectorAssembler]
```

### Key Transformations
1. **Join Operation:** Orders are matched with order items via `order_id` to link customers to the prices paid for products.
2. **Aggregation:** Total spending is calculated per unique `customer_id` using a `groupBy` and `sum` aggregation:
   $$\text{total\_spent}_c = \sum_{i \in \text{Items}_c} \text{price}_i$$
3. **Thresholding (Labeling):**
   $$\text{label} = \begin{cases} 1 & \text{if } \text{total\_spent} > 500 \\ 0 & \text{otherwise} \end{cases}$$
4. **Feature Assembly:** The continuous variable `total_spent` is formatted into a PySpark Vector representation using `VectorAssembler`.

---

## 4. Methodology & Model Configurations

- **Algorithm:** Logistic Regression (`pyspark.ml.classification.LogisticRegression`)
- **Data Splitting:** 
  - **Training Set:** 70% of the dataset
  - **Testing Set:** 30% of the dataset
  - **Random Seed:** `42` (for consistency and reproducibility)
- **Evaluation Metric:** Area Under the ROC Curve (AUC)

---

## 5. Model Performance Analysis

### Evaluation Result
- **Area Under ROC (AUC) Score:** **`1.0000` (100%)**

> **Note on target leakage:**
> 
> The AUC score is exactly 1.0 because the target label is a **direct deterministic function** of the input feature. 
> - **Input Feature:** `total_spent`
> - **Target Label:** `total_spent > 500`
> 
> Since a Logistic Regression model defines a linear decision boundary ($w \cdot x + b = 0$), it is mathematically trivial for the optimizer to find a weight ($w > 0$) and a bias ($b \approx -500 \cdot w$) that perfectly separates the two classes. 
> While this verifies that the PySpark optimization and pipeline are functioning properly, in a real-world predictive environment, this represents **target leakage**. To make the model truly predictive of *future* customer behavior, the features must be independent of the label definition.

---

## 6. Recommendations for Model Improvement

To transition this script from a baseline demonstration to a predictive system for Olist, the following enhancements should be implemented:

1. **Eliminate Target Leakage:**
   - Define the label based on *future* customer actions (e.g., "Will this customer purchase next month?").
   - Use features computed from *historical* transactions prior to that prediction window (e.g., total spend in Month 1 to predict high value in Month 2).

2. **Feature Expansion (RFM Analysis):**
   Add features that describe customer behavior beyond just spend:
   - **Recency:** Days since last purchase.
   - **Frequency:** Total number of orders placed.
   - **Monetary Value:** Average order value (AOV) instead of cumulative sum.
   - **Behavioral Indicators:** Product category diversity, shipping cost ratio, and seller count per order.

3. **Incorporate Other PySpark Classifiers:**
   Compare Logistic Regression against non-linear algorithms:
   - `DecisionTreeClassifier`
   - `RandomForestClassifier`
   - `GBTClassifier` (Gradient-Boosted Trees)

4. **Add Metric Evaluation:**
   Enhance evaluation to output a full confusion matrix, F1-Score, Precision, and Recall using `MulticlassClassificationEvaluator` to account for class imbalance, since the number of customers spending > 500 BRL is a minority.

---

## 7. Business Application

When deployed with independent features, this model enables several strategic business decisions:
- **Optimized Marketing Spend:** Target promotional budgets only at customers predicted to be "High Value" but who show a decline in order frequency (churn risk).
- **Dynamic Pricing & Loyalty Incentives:** Automatically enroll customers who cross a certain predicted probability of becoming high-value into Olist Prime or cashback rewards.
- **Product Recommendation Alignment:** Recommend high-margin items to customers classified as high-value, while targeting price-sensitive/standard customers with discounts and clearance items.
