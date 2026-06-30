# E-Commerce Big Data Analytics System

## Project Overview

This project implements a big data analytics system for an e-commerce platform using:

* **MongoDB** for document-based data storage
* **HBase** for time-series and user session data
* **Apache Spark** for distributed data processing and analytics
* **Python** for data loading and visualizations

The system analyzes customer behavior, product performance, and business metrics using a synthetic e-commerce dataset.

---

## Technologies Used

* Python 3
* MongoDB
* HBase
* Apache Spark (PySpark)
* Pandas
* Matplotlib
* Faker (for dataset generation)

---

## Project Structure

```text
project/
│
├── data/                  # Generated JSON dataset
├── mongodb/               # MongoDB scripts
├── hbase/                 # HBase scripts
├── spark/                 # Spark applications
├── spark/cleaned/         # Cleaned JSON files
├── spark/output/          # Analytics outputs
├── visualizations/        # Generated charts
├── report/                # Technical report
└── README.md
```

---

## Dataset Files

* `users.json`
* `products.json`
* `categories.json`
* `transactions.json`
* `sessions_*.json`

---

## Part 1: Data Storage

### MongoDB Collections

* users
* products
* categories
* transactions

### HBase Tables

* user_sessions
* product_metrics

---

## Part 2: Spark Analytics

### Data Cleaning

* Removed duplicates
* Handled missing values
* Standardized date formats
* Saved cleaned data as JSON files

### Analytics Performed

* Product recommendation analysis
* Cohort analysis
* Revenue analysis
* Customer segmentation

---

## Part 3: Analytics Integration

Integrated data from:

* MongoDB (users and transactions)
* HBase (session data)

Implemented:

* Funnel Conversion Analysis

---

## Part 4: Visualizations

Created visualizations for:

* Top Products
* Product Recommendations
* Revenue Over Time
* User Segmentation
* Conversion Funnel

---

## Running the Project

### Install Dependencies

```bash
pip install pyspark pandas matplotlib pymongo happybase faker
```

### Generate Dataset

```bash
python dataset_generator.py
```

### Run Spark Jobs

```bash
spark-submit clean_data.py
spark-submit product_recommendations.py
spark-submit cohort_analysis.py
spark-submit clv_analysis.py
```

## Key Business Insights

* A small group of customers generates most of the revenue.
* Some products are frequently purchased together, creating cross-selling opportunities.
* Revenue differs significantly across product categories.
* The largest drop-off in the customer journey occurs between cart and purchase.

---

## Author

**Ugizwenayo Divine**

Master's Student in Big data
Big Data Analytics Project
