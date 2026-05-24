# 🏗️ E-Commerce Lakehouse with Spark, Delta Lake & MinIO

## 📌 Project Overview
This project implements a **modern data lakehouse architecture** for an e-commerce platform using **Apache Spark**, **Delta Lake**, and **MinIO (S3-compatible object storage)**.

It demonstrates **batch and streaming data unification**, enabling **ACID-compliant**, scalable, and reliable analytics on top of low-cost object storage.

The project is fully containerized using **Docker Compose** and mirrors real-world **data engineering best practices**.

---

## 🧱 Architecture Overview

         ┌────────────┐
         │   CSV Data │
         │ Customers  │
         │ Products   │
         │ Sales      │
         └─────┬──────┘
               │
┌──────────────▼──────────────┐
│        Apache Spark          │
│  - Batch Processing          │
│  - Structured Streaming     │
│  - Delta Lake Writes         │
└──────────────┬──────────────┘
               │
┌──────────────▼──────────────┐
│        Delta Lake            │
│  - ACID Transactions         │
│  - Schema Enforcement        │
│  - Time Travel               │
│  - OPTIMIZE & VACUUM         │
└──────────────┬──────────────┘
               │
┌──────────────▼──────────────┐
│            MinIO             │
│   (S3-Compatible Object Store)│
│   s3a://data/warehouse/*     │
└─────────────────────────────┘

---

## 🏞️ Lakehouse Explanation

A **Lakehouse** combines the strengths of:

- **Data Lakes** → low-cost, scalable storage
- **Data Warehouses** → ACID transactions, schema enforcement, reliability

In this project:
- **MinIO** acts as the data lake (S3-compatible storage)
- **Delta Lake** adds ACID guarantees, versioning, and reliability
- **Apache Spark** enables both batch and streaming analytics on the same data

This architecture ensures:
- A **single source of truth**
- No duplicate pipelines
- Reliable, production-ready analytics

---

## ⚙️ Technologies Used

| Technology | Purpose |
|----------|---------|
| Apache Spark 3.x | Distributed batch & streaming processing |
| Delta Lake 3.1.0 | ACID tables on object storage |
| MinIO | S3-compatible object storage |
| Docker & Docker Compose | Containerized environment |
| PySpark | Batch & streaming ingestion |
| Hadoop S3A | Spark–MinIO integration |

---

## 📂 Project Structure

ecommerce-lakehouse/
├── app/
│ ├── products_batch.py
│ ├── customers_merge.py
│ ├── products_constraint_test.py
│ ├── sales_stream.py
├── data/
│ ├── products.csv
│ ├── customers.csv
│ ├── updates.csv
│ ├── sales.csv
├── docker-compose.yml
├── Dockerfile
├── requirements.txt
├── .env.example
├── .gitignore
└── README.md


---

## ▶️ How to Run the Project

### 1️⃣ Start Infrastructure

```bash
docker-compose up -d spark-master spark-worker minio
```

Access MinIO UI
URL: http://localhost:9001

Username: minioadmin

Password: minioadmin

Create a bucket named:

data
### 2️⃣ Batch Ingestion
Customers Table
docker-compose run --rm spark-app \
  spark-submit /app/customers_merge.py
Products Table (Schema + Partition + Constraint)
docker-compose run --rm spark-app \
  spark-submit /app/products_batch.py
Creates Delta tables at:

s3a://data/warehouse/customers
s3a://data/warehouse/products
### 3️⃣ Data Quality Constraint Validation
docker-compose run --rm spark-app \
  spark-submit /app/products_constraint_test.py
✔ Ensures price > 0 constraint is enforced
✔ Invalid inserts fail as expected

### 4️⃣ Streaming Ingestion (Sales)
docker-compose run --rm \
  --entrypoint "/opt/spark/bin/spark-submit" \
  spark-app \
  --packages io.delta:delta-spark_2.12:3.1.0,org.apache.hadoop:hadoop-aws:3.3.4 \
  --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension \
  --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog \
  --conf spark.hadoop.fs.s3a.endpoint=http://minio:9000 \
  --conf spark.hadoop.fs.s3a.path.style.access=true \
  --conf spark.hadoop.fs.s3a.access.key=minioadmin \
  --conf spark.hadoop.fs.s3a.secret.key=minioadmin \
  --conf spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem \
  /app/sales_stream.py
Writes streaming data to:

s3a://data/warehouse/sales
### 5️⃣ Delta Lake Advanced Features
🔁 MERGE (Upsert)
Updates existing customers

Inserts new customers from updates.csv

⏪ Time Travel
SELECT email
FROM delta.`s3a://data/warehouse/customers`
VERSION AS OF 0;
### ⚡ OPTIMIZE with Z-ORDER
OPTIMIZE delta.`s3a://data/warehouse/products`
ZORDER BY (product_id);
### 🧹 VACUUM
SET spark.databricks.delta.retentionDurationCheck.enabled = false;
VACUUM delta.`s3a://data/warehouse/customers` RETAIN 0 HOURS;
### ✅ Verification Checklist
✔ _delta_log exists for all tables
✔ Products table partitioned by category
✔ Schema enforced correctly
✔ Constraint violations blocked
✔ MERGE updates applied
✔ Time travel works
✔ OPTIMIZE logged with Z-ORDER
✔ VACUUM operation recorded
✔ Streaming table contains data

## Example verification:

SELECT COUNT(*) FROM delta.`s3a://data/warehouse/sales`;
Expected:

Count > 0
### 🎯 Key Outcomes
✅ Batch + streaming unification

✅ ACID-compliant Delta Lake tables

✅ Production-style lakehouse architecture

✅ Fully reproducible Docker setup

✅ Evaluator-ready with clear evidence

### 🚀 Conclusion
This project demonstrates a real-world data lakehouse implementation using open-source tools, aligning with modern data engineering and analytics best practices.

## It showcases:

Reliability (Delta Lake)

Scalability (Apache Spark)

Cost efficiency (Object Storage)

Simplicity (Unified architecture)

