# 🍔 Real-Time Food Delivery Data Engineering Pipeline

![Python](https://img.shields.io/badge/Python-3776AB?logo=python&logoColor=white)
![Apache Spark](https://img.shields.io/badge/Apache%20Spark-E25A1C?logo=apachespark&logoColor=white)
![Apache Airflow](https://img.shields.io/badge/Apache%20Airflow-017CEE?logo=apacheairflow&logoColor=white)
![AWS](https://img.shields.io/badge/AWS-232F3E?logo=amazonwebservices&logoColor=white)
![SQL](https://img.shields.io/badge/SQL-Data%20Warehouse-336791)

## 📌 Project Overview

An end-to-end, cloud-based data engineering project that simulates food delivery orders, ingests them through Amazon Kinesis Data Streams, processes them using PySpark Structured Streaming on Amazon EMR, and stores the processed records in Amazon Redshift for analytical reporting.

The pipeline combines batch loading of customer, restaurant, and delivery rider dimensions with streaming ingestion of order transactions. Apache Airflow orchestrates the workflows, while AWS CodeBuild automates the deployment of pipeline assets to Amazon S3.

## 🎯 Project Objectives

- Build an event-driven ingestion pipeline for food delivery transactions.
- Process JSON order events using distributed stream processing.
- Implement schema-based parsing, event-time watermarking, and duplicate handling.
- Design a dimensional data warehouse for business analytics.
- Automate batch ingestion, streaming job submission, and deployment.
- Enable SQL-based analysis of order activity, restaurant performance, and delivery efficiency.

## 🏗️ System Architecture

```mermaid
flowchart TD
    A[Python Mock Order Generator] --> B[Amazon Kinesis Data Streams]
    B --> C[Amazon EMR / PySpark Structured Streaming]
    C --> D[Amazon Redshift / factOrders]
    C --> E[Amazon S3 / Streaming Checkpoints]
    F[Dimension CSV Files] --> G[Amazon S3 / Dimension Data]
    G --> H[Apache Airflow / Dimension Load DAG]
    H --> I[Amazon Redshift / Dimension Tables]
    H --> J[Apache Airflow / EMR Submission DAG]
    J --> C
    K[AWS CodeBuild] --> L[Amazon S3 / DAGs, Scripts and JDBC Driver]
    L --> H
    L --> C
    D --> M[SQL Analytics and Reporting]
    I --> M
```

### Data Pipeline Workflow

1. **Data generation:** Python, Pandas, and Faker generate 1,000 mock orders, using customer, restaurant, and rider IDs from the supplied CSV files.
2. **Data ingestion:** Boto3 publishes JSON records to the `incoming-food-order-data` Kinesis stream, using `OrderID` as the partition key.
3. **Batch ETL:** Airflow creates the Redshift data mart and loads dimension data from S3 into Redshift.
4. **Job orchestration:** Airflow triggers a second DAG that submits a `spark-submit` step to an existing EMR cluster.
5. **Stream processing:** PySpark reads Kinesis events, parses the JSON schema, and applies a 10-minute event-time watermark with deduplication by `OrderID`.
6. **Data warehousing:** Spark uses `foreachBatch` and JDBC append writes to load records into the Redshift fact table, with a five-second processing trigger.
7. **Checkpointing:** Streaming progress is stored in Amazon S3.
8. **Analytics:** SQL queries combine fact and dimension tables to derive business KPIs. A dashboard can be built on top of the warehouse but is not included in this repository.

## 🛠️ Technology Stack

| Technology | Purpose |
|---|---|
| Python | Mock data generation and pipeline scripting |
| Pandas | Reading dimension CSV files |
| Faker | Generating synthetic order timestamps |
| Boto3 | Publishing records to AWS Kinesis |
| Amazon Kinesis Data Streams | Streaming data ingestion |
| Apache Spark / PySpark | Distributed stream processing |
| Amazon EMR | Running Spark workloads |
| Apache Airflow | Workflow orchestration |
| Amazon S3 | Storage for dimensions, scripts, DAGs, and checkpoints |
| Amazon Redshift | Analytical data warehouse |
| AWS CodeBuild | Automated deployment of pipeline assets |
| Redshift JDBC Driver | Database connectivity |
| SQL | Data definition and business analysis |

## 📁 Repository Structure

Organize the supplied files as follows to match the paths expected by `buildspec.yml` and the data generator:

```text
food-delivery-data-engineering/
├── dags/
│   ├── airflow_to_emr.py
│   └── dim_load_dag.py
├── data_for_dims/
│   ├── dimCustomers.csv
│   ├── dimDeliveryRiders.csv
│   └── dimRestaurants.csv
├── scripts/
│   └── pyspark_streaming.py
├── jars/
│   └── redshift-jdbc42-2.1.0.12.jar
├── buildspec.yml
├── dwh_create_table_commands.sql
├── mock_data_generator.py
└── README.md
```

| File | Description |
|---|---|
| `mock_data_generator.py` | Generates and publishes synthetic food order events |
| `dim_load_dag.py` | Creates the data mart tables, loads dimensions, and triggers the EMR submission DAG |
| `airflow_to_emr.py` | Submits the PySpark job to an existing EMR cluster |
| `pyspark_streaming.py` | Parses, deduplicates, and writes streamed order events to Redshift |
| `dwh_create_table_commands.sql` | Standalone SQL definitions for the schema and tables |
| `buildspec.yml` | Copies DAGs, CSVs, scripts, and JDBC driver to S3 |

## 📊 Dataset Description

| Dataset | Records | Description |
|---|---:|---|
| `dimCustomers.csv` | 200 | Customer master data |
| `dimRestaurants.csv` | 50 | Restaurant master data |
| `dimDeliveryRiders.csv` | 30 | Rider master data |
| Generated order events | 1,000 per run | Synthetic food delivery transactions |

The supplied dimension CSV files contain 280 records in total. Their respective ID columns are unique in the uploaded data. Order IDs start at 5000 and end at 5999 in each generator run.

### Order Event Fields

| Field | Description |
|---|---|
| OrderID | Unique order identifier within one generator run |
| CustomerID | Customer identifier |
| RestaurantID | Restaurant identifier |
| RiderID | Delivery rider identifier |
| OrderDate | Random timestamp within the preceding 30 days |
| DeliveryTime | Simulated delivery time, 15–60 minutes |
| OrderValue | Simulated order value, 10–100 |
| DeliveryFee | Simulated delivery fee, 2–10 |
| TipAmount | Simulated tip amount, 0–20 |
| OrderStatus | Delivered, Cancelled, Processing, or On the way |

The generator does not specify a currency. The order values should not be interpreted as real commercial transactions.

## 🗄️ Data Warehouse Design

The Amazon Redshift schema `food_delivery_datamart` uses a star schema with one central fact table and three dimension tables.

```mermaid
erDiagram
    dimCustomers ||--o{ factOrders : places
    dimRestaurants ||--o{ factOrders : prepares
    dimDeliveryRiders ||--o{ factOrders : handles
    dimCustomers {
        INT CustomerID PK
        VARCHAR CustomerName
        VARCHAR CustomerEmail
        VARCHAR CustomerPhone
        VARCHAR CustomerAddress
        DATE RegistrationDate
    }
    dimRestaurants {
        INT RestaurantID PK
        VARCHAR RestaurantName
        VARCHAR CuisineType
        VARCHAR RestaurantAddress
        DECIMAL RestaurantRating
    }
    dimDeliveryRiders {
        INT RiderID PK
        VARCHAR RiderName
        VARCHAR RiderPhone
        VARCHAR RiderVehicleType
        VARCHAR VehicleID
        DECIMAL RiderRating
    }
    factOrders {
        INT OrderID PK
        INT CustomerID FK
        INT RestaurantID FK
        INT RiderID FK
        TIMESTAMP OrderDate
        INT DeliveryTime
        DECIMAL OrderValue
        DECIMAL DeliveryFee
        DECIMAL TipAmount
        VARCHAR OrderStatus
    }
```

**Fact table grain:** One record per food delivery order is the intended design. Redshift primary and foreign key constraints are informational, so the pipeline must maintain uniqueness and referential integrity itself.

## 🚀 Setup and Execution

### 1. Prerequisites

- Python 3, pip, Git, and AWS CLI.
- An AWS account with access to S3, Kinesis, EMR, Redshift, and CodeBuild.
- An Apache Airflow environment with compatible Amazon and PostgreSQL provider packages.
- An EMR release with a compatible Spark/Scala runtime and Kinesis connector.
- A Redshift database and appropriate IAM roles, network access, and database permissions.

AWS resources are not provisioned automatically by the supplied code. Running this project can incur cloud charges.

### 2. Clone and Install Dependencies

```bash
git clone https://github.com/YOUR_USERNAME/food-delivery-data-engineering.git
cd food-delivery-data-engineering
python -m pip install pandas faker boto3
```

Replace the repository URL with your own. The above dependencies are for the data generator. Airflow and Spark dependencies must be installed in their respective environments using compatible versions.

### 3. Configure AWS Resources

Create a Kinesis Data Stream named `incoming-food-order-data` in `us-east-1`, or change both producer and consumer configurations to use your own stream and region. Configure the AWS CLI/SDK credentials and region for the producer. Provision an EMR cluster, a Redshift database, and S3 locations for DAGs, dimension data, scripts, the JDBC driver, checkpoints, and temporary data.

Replace the existing hard-coded S3 bucket names, EMR cluster ID, Redshift JDBC endpoint, and other environment-specific settings in the Python scripts and `buildspec.yml` before deployment.

### 4. Configure Airflow

The source DAGs expect these connections:

| Connection ID | Purpose |
|---|---|
| `aws_default` | Access to AWS services |
| `redshift_connection_id` | Redshift database connection |

The EMR submission DAG currently reads these Airflow Variables:

| Variable | Purpose |
|---|---|
| `redshift_user` | Database username |
| `redshift_password` | Database password |
| `aws_access_key` | AWS access key ID |
| `aws_secret_key` | AWS secret access key |

**Security recommendation:** Refactor the job to use IAM roles and a secrets backend instead of passing long-lived AWS keys and database passwords as Spark command-line arguments. Do not commit real credentials or disclose sensitive deployment configuration in a public GitHub repository.

### 5. Deploy Pipeline Assets

Configure an AWS CodeBuild project with this repository as its source and `buildspec.yml` as its build specification. Grant the build role permission to upload the required assets to the configured S3 buckets.

The supplied buildspec copies the `dags`, `data_for_dims`, `scripts`, and `jars` directories to S3. It does not run automated tests or provision infrastructure. Configure the Airflow environment to read the deployed DAGs.

### 6. Initialize the Warehouse and Start Streaming

Before running the DAG, address the dependency and rerun issues in the implementation notes below.

Trigger the Airflow DAG:

```bash
airflow dags trigger create_and_load_dim
```

The DAG creates the data mart and loads dimensions, then triggers `submit_pyspark_streaming_job_to_emr`. The second DAG submits the Spark job to EMR. Monitor the EMR step to confirm the streaming consumer has started.

The standalone `dwh_create_table_commands.sql` is an alternative for manually creating the schema and tables in a fresh database; it is not required when using the initialization DAG.

### 7. Generate Streaming Data

Start the producer **after** the streaming consumer is running, because the Kinesis source is configured with `startingPosition=latest` for a fresh checkpoint.

```bash
python mock_data_generator.py
```

The generator publishes 1,000 synthetic orders. The Spark application is designed to process arriving records and append them to `food_delivery_datamart.factOrders`.

### 8. Validate the Output

Run these queries in Redshift:

```sql
SELECT COUNT(*) AS customer_count FROM food_delivery_datamart.dimCustomers;
SELECT COUNT(*) AS restaurant_count FROM food_delivery_datamart.dimRestaurants;
SELECT COUNT(*) AS rider_count FROM food_delivery_datamart.dimDeliveryRiders;
SELECT COUNT(*) AS loaded_orders FROM food_delivery_datamart.factOrders;
```

Expected dimension counts from the supplied files are 200, 50, and 30. The loaded order count depends on stream arrival, checkpoint state, watermarking, and successful writes; it is not verified to equal 1,000.

## 📈 Business Analytics and Sample SQL Queries

These example queries are proposed analytical use cases, not measured results from a live deployment.

### 1. Order Performance KPIs

```sql
SELECT
    COUNT(*) AS total_orders,
    SUM(CASE WHEN OrderStatus = 'Delivered' THEN OrderValue ELSE 0 END)
        AS delivered_order_value,
    AVG(CASE WHEN OrderStatus = 'Delivered' THEN DeliveryTime END)
        AS avg_delivery_minutes,
    ROUND(100.0 * SUM(CASE WHEN OrderStatus = 'Cancelled' THEN 1 ELSE 0 END)
        / NULLIF(COUNT(*), 0), 2) AS cancellation_rate_pct
FROM food_delivery_datamart.factOrders;
```

### 2. Top 5 Restaurants by Delivered Order Value

```sql
SELECT r.RestaurantName,
       COUNT(*) AS delivered_orders,
       SUM(o.OrderValue) AS delivered_order_value
FROM food_delivery_datamart.factOrders o
JOIN food_delivery_datamart.dimRestaurants r
    ON o.RestaurantID = r.RestaurantID
WHERE o.OrderStatus = 'Delivered'
GROUP BY r.RestaurantID, r.RestaurantName
ORDER BY delivered_order_value DESC
LIMIT 5;
```

### 3. Daily Order Trends

```sql
SELECT CAST(OrderDate AS DATE) AS order_day,
       COUNT(*) AS total_orders,
       SUM(CASE WHEN OrderStatus = 'Delivered' THEN OrderValue ELSE 0 END)
           AS delivered_order_value
FROM food_delivery_datamart.factOrders
GROUP BY CAST(OrderDate AS DATE)
ORDER BY order_day;
```

### 4. Delivery Rider Performance

```sql
SELECT r.RiderID, r.RiderName,
       COUNT(*) AS completed_deliveries,
       ROUND(AVG(o.DeliveryTime), 2) AS avg_delivery_minutes,
       SUM(o.TipAmount) AS total_tips
FROM food_delivery_datamart.factOrders o
JOIN food_delivery_datamart.dimDeliveryRiders r
    ON o.RiderID = r.RiderID
WHERE o.OrderStatus = 'Delivered'
GROUP BY r.RiderID, r.RiderName
ORDER BY completed_deliveries DESC;
```

### 5. Customer Order Frequency

```sql
SELECT CustomerID,
       COUNT(*) AS completed_orders,
       SUM(OrderValue) AS total_order_value
FROM food_delivery_datamart.factOrders
WHERE OrderStatus = 'Delivered'
GROUP BY CustomerID
ORDER BY completed_orders DESC
LIMIT 10;
```

## ✨ Key Features

- Hybrid batch and streaming data processing.
- Explicit JSON event schema and typed order fields.
- Five-second Spark processing trigger.
- Event-time watermarking and stateful deduplication configuration.
- S3-based streaming checkpoints.
- Airflow-driven orchestration of data loading and EMR submission.
- Dimensional modeling for analytical queries.
- Automated S3 asset deployment using CodeBuild.

## ⚠️ Implementation Notes and Limitations

This README documents the supplied implementation. The AWS pipeline has not been deployed or integration-tested as part of this documentation.

- The dimension initialization DAG drops and recreates tables, including the fact table. Use it only in a disposable development environment unless refactored for safe, incremental loading. Drop dependent fact tables before dimensions.
- The streaming DAG trigger currently depends on dimension loads but not explicitly on `create_factOrders`. Add that dependency to avoid starting the consumer before the fact table exists.
- The generator restarts order IDs at 5000 every run. Use persistent unique IDs for repeated or concurrent runs.
- The mock order timestamps span 30 days, whereas the watermark is 10 minutes. Historical events may be treated as late depending on watermark progression and Spark behavior; align generated event times and the streaming policy with the intended test.
- JDBC append inside `foreachBatch` does not by itself guarantee exactly-once delivery. Add an idempotent staging-and-merge strategy for retries and duplicate prevention.
- Verify the compatibility of the Kinesis connector, Spark version, Scala version, Redshift JDBC driver, and Airflow providers. The submitted package list references both Spark 3.0 and Spark 3.5 connector builds; compatibility has not been established. The Redshift community connector is listed in the EMR submission, but the actual sink uses generic JDBC.
- Avoid storing or publishing personal information. Confirm the supplied dimension data is synthetic or suitably anonymized before making the CSV files public. Verify that redistribution of the bundled JDBC JAR is permitted; otherwise document how to obtain it from an authorized source.

## 🔮 Future Enhancements

- Connect Power BI to Redshift for an interactive food delivery analytics dashboard.
- Add data quality checks, schema validation, and a dead-letter stream.
- Implement idempotent Redshift writes and incremental dimension loading.
- Replace static credentials with IAM roles and AWS Secrets Manager.
- Add CloudWatch monitoring, alerts, automated tests, and infrastructure as code.
- Develop additional KPIs for order cancellation, customer retention, and service performance.

## 📝 Conclusion

This project demonstrates a cloud data engineering architecture integrating event streaming, distributed processing, workflow orchestration, and dimensional data warehousing. It provides a foundation for near-real-time food delivery analytics and further production-grade enhancements.

---

If you find this project useful, consider giving the repository a ⭐.
