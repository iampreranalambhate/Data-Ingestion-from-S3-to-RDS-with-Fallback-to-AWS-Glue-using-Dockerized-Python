#  Data Ingestion from S3 to RDS with Fallback to AWS Glue using Dockerized Python

This project implements a **fault-tolerant data ingestion pipeline** that reads CSV data from Amazon S3, pushes it into an Amazon RDS (MySQL-compatible) database, and automatically falls back to AWS Glue Data Catalog if the RDS upload fails — all running inside a Docker container.

The goal is to demonstrate a real-world **ETL pipeline** with resilience, containerization, and integration of multiple AWS managed services.


##  Architecture

```
S3 Bucket (CSV File)
        ↓
Dockerized Python App
        ↓
  RDS MySQL (Primary)
        ↓ (If fails)
AWS Glue Data Catalog (Fallback)
```

![architecture diagram](./images/architecture-dia.png)

| Component | Value |
|---|---|
| **Source** | Amazon S3 (CSV file) |
| **Primary Destination** | Amazon RDS (MySQL) |
| **Fallback** | AWS Glue Data Catalog |
| **Runtime** | Docker Container (Python 3.11-slim) |
| **Region** | ap-south-1 (Mumbai) |


##  Project Theory & Background

### What is a Data Ingestion Pipeline?

A **data ingestion pipeline** is a system that automatically collects, transforms, and loads data from a source into a destination for storage or analysis. This project implements a simple ETL (Extract, Transform, Load) pattern using AWS services.

### What is Amazon S3?

**Amazon S3 (Simple Storage Service)** is a scalable object storage service. Here, it acts as the **data source** — storing the CSV file that will be read and ingested into the database.

### What is Amazon RDS?

**Amazon RDS (Relational Database Service)** is a managed relational database service supporting engines like MySQL, PostgreSQL, and others. In this project, RDS serves as the **primary destination** for the ingested data — structured rows are inserted into a MySQL table.

### What is AWS Glue?

**AWS Glue** is a fully managed ETL service and Data Catalog. When RDS is unavailable or the upload fails, the pipeline **falls back to Glue** by registering the dataset's schema and S3 location in the Glue Data Catalog. This allows the data to remain queryable via services like Amazon Athena.

### What is Docker?

**Docker** is a containerization platform that packages an application and all its dependencies into a portable image. Running the Python script inside Docker ensures that it works consistently across any environment — local machine, EC2, or CI/CD pipelines — without dependency conflicts.

### Why Use a Fallback Strategy?

In production pipelines, database connectivity can fail due to network issues, misconfigured security groups, or service outages. A **fallback mechanism** ensures:

| Without Fallback | With Fallback |
|---|---|
| Data lost on failure | Data preserved in S3 + registered in Glue |
| Pipeline crashes | Pipeline completes with alternate path |
| Manual recovery needed | Fully automated handling |
| No observability | Glue catalog maintains schema metadata |

### Project Workflow

1. The Python script reads a CSV file from the specified S3 bucket using `boto3`.
2. It attempts to connect to RDS and insert the data using `SQLAlchemy` + `pymysql`.
3. If the RDS connection or insert fails, the script catches the exception and calls the Glue fallback.
4. The fallback creates an **external table** in the Glue Data Catalog pointing to the S3 location.
5. Everything runs inside a Docker container, launched with environment variables for credentials and config.


##  AWS Services Used

| Service | Purpose |
|---|---|
| **Amazon S3** | Source storage for the CSV file |
| **Amazon RDS (MySQL)** | Primary database destination |
| **AWS Glue** | Fallback Data Catalog for schema registration |
| **AWS IAM** | Access control and permissions |
| **Docker** | Containerized runtime for the Python app |


##  Project Structure

```
s3-rds-glue-project/
│
├── ingest.py
├── Dockerfile
├── requirements.txt
└── README.md
```


##  Project Implementation

### 1️. Create S3 Bucket and Upload CSV

An S3 bucket was created and a CSV file (`data.csv`) was uploaded to serve as the data source.


**Upload via AWS CLI:**

```bash
aws s3 cp data.csv s3://my-data-ingestion-bucketexit/
aws s3 ls
```

![S3 Upload via CLI — data.csv uploaded successfully](./images/1.png)

After uploading, the S3 console confirms the file is present in the bucket.

![S3 Console — data.csv visible in my-data-ingestion-bucketexit](./images/2.png)

---

### 2️. Create RDS MySQL Database

An RDS MySQL instance was created to act as the primary data destination.

- **DB Identifier:** `mydb`
- **Engine:** MySQL Community
- **Username:** admin
- **Public Access:** Yes
- **Region:** ap-south-1

The RDS console confirms the database was successfully created and connected to an EC2 instance.

![RDS Console — mydb created and connected to EC2 instance](./images/3.png)

---

### 3️. Create AWS Glue Database

A Glue database was created to serve as the fallback catalog when RDS is unavailable.

- Go to **AWS Glue → Databases → Create Database**
- **Database Name:** `my_glue_db`
- **Description:** mydbglue

---

### 4️. IAM Permissions Required

The IAM user or role must have the following permissions:

- `AmazonS3FullAccess`
- `AmazonRDSFullAccess`
- `AWSGlueConsoleFullAccess`

---

### 5️. Python Script — `ingest.py`

The core script reads from S3, attempts an RDS insert, and falls back to Glue on failure.

```python
import boto3
import pandas as pd
from sqlalchemy import create_engine
import os

S3_BUCKET = os.getenv("S3_BUCKET")
S3_KEY = os.getenv("S3_KEY")

RDS_HOST = os.getenv("RDS_HOST")
RDS_USER = os.getenv("RDS_USER")
RDS_PASSWORD = os.getenv("RDS_PASSWORD")
RDS_DB = os.getenv("RDS_DB")
RDS_TABLE = os.getenv("RDS_TABLE")

GLUE_DB = os.getenv("GLUE_DB")
GLUE_TABLE = os.getenv("GLUE_TABLE")
GLUE_S3_LOCATION = os.getenv("GLUE_S3_LOCATION")

AWS_REGION = os.getenv("AWS_REGION", "us-east-1")

def read_from_s3():
    print("Reading file from S3...")
    s3 = boto3.client("s3", region_name=AWS_REGION)
    obj = s3.get_object(Bucket=S3_BUCKET, Key=S3_KEY)
    df = pd.read_csv(obj["Body"])
    print("Data read from S3 successfully")
    return df

def push_to_rds(df):
    try:
        print("Trying to push data to RDS...")
        engine = create_engine(
            f"mysql+pymysql://{RDS_USER}:{RDS_PASSWORD}@{RDS_HOST}/{RDS_DB}"
        )
        df.to_sql(RDS_TABLE, con=engine, if_exists="append", index=False)
        print("Data pushed to RDS successfully")
        return True
    except Exception as e:
        print("RDS upload failed:", e)
        return False

def fallback_to_glue(df):
    print("Falling back to AWS Glue...")
    glue = boto3.client("glue", region_name=AWS_REGION)

    try:
        glue.create_table(
            DatabaseName=GLUE_DB,
            TableInput={
                "Name": GLUE_TABLE,
                "StorageDescriptor": {
                    "Columns": [{"Name": col, "Type": "string"} for col in df.columns],
                    "Location": GLUE_S3_LOCATION,
                    "InputFormat": "org.apache.hadoop.mapred.TextInputFormat",
                    "OutputFormat": "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat",
                    "SerdeInfo": {
                        "SerializationLibrary": "org.openx.data.jsonserde.JsonSerDe",
                        "Parameters": {"serialization.format": "1"}
                    }
                },
                "TableType": "EXTERNAL_TABLE"
            }
        )
        print("Glue table created successfully!")
    except glue.exceptions.AlreadyExistsException:
        print("Glue table already exists!")

def main():
    df = read_from_s3()
    success = push_to_rds(df)
    if not success:
        fallback_to_glue(df)

if __name__ == "__main__":
    main()
```

---

### 6️. Create `requirements.txt`

```
boto3
pandas
sqlalchemy
pymysql
```

---

### 7️. Create `Dockerfile`

```Dockerfile
FROM python:3.11-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY ingest.py .

CMD ["python", "ingest.py"]
```

---

### 8️. Build Docker Image

```bash
docker build -t s3-rds-glue-app .
```

The build process pulls the Python base image and installs all required dependencies.

![Docker Build — pulling Python 3.11-slim and installing dependencies](./images/5.png)

---

### 9️. Run Docker Container

The container is launched with all required AWS credentials and configuration passed as environment variables:

```bash
docker run \
  -e AWS_ACCESS_KEY_ID=<your-key> \
  -e AWS_SECRET_ACCESS_KEY=<your-secret> \
  -e AWS_DEFAULT_REGION=ap-south-1 \
  -e S3_BUCKET=my-data-ingestion-bucketexit \
  -e S3_KEY=data.csv \
  -e RDS_ENDPOINT=mydb.cnc2sas4gez1.ap-south-1.rds.amazonaws.com \
  -e RDS_USER=admin \
  -e RDS_PASSWORD=<your-password> \
  -e RDS_DB=mydb \
  -e RDS_TABLE=users \
  -e GLUE_DB=my_glue_db \
  -e GLUE_TABLE=fallback_table \
  -e GLUE_S3_LOCATION=s3://my-data-ingestion-bucketexit/ \
  s3-rds-glue-app
```

The terminal output confirms the data was read from S3 and successfully pushed to RDS. The MySQL query verifies the records are present in the `users` table.

![Docker Run Output — Data pushed to RDS; MySQL query showing 3 inserted rows](./images/6.png)

---

### 10. Verify Output

#### RDS Verification

Connect to MySQL and run:

```sql
use mydb;
select * from users;
```
![MySQL Query Output — 3 rows in users table; fallback_table visible in Glue](./images/op.png)

#### Glue Fallback Verification

When RDS is unavailable, the script creates a table in the Glue Data Catalog. The Glue console confirms 2 tables were registered in `my_glue_db` — `fallback_table` and `my_glue_db` — both pointing to the S3 location.

AWS Glue → Databases → `my_glue_db` → Tables

![AWS Glue Console — my_glue_db showing fallback_table and my_glue_db tables](./images/6.png)


##  Challenges & Fixes

| Challenge | Fix Applied |
|---|---|
| IAM permission issues | Attached `AmazonS3FullAccess`, `AmazonRDSFullAccess`, and `AWSGlueConsoleFullAccess` to the IAM user |
| RDS connectivity from Docker | Enabled public access on RDS and updated the security group inbound rules |
| Docker networking to RDS | Used the full RDS endpoint hostname (not localhost) in the environment variable |
| Glue API structure complexity | Referenced AWS Boto3 docs; used `AlreadyExistsException` to handle idempotent table creation |
| Missing environment variables | Validated all env vars were passed correctly using `os.getenv()` with sensible defaults |


##  Summary

This project successfully implements a **fault-tolerant ETL pipeline** using AWS and Docker:

- A **Dockerized Python script** reads CSV data from Amazon S3 using `boto3` and `pandas`.
- The data is pushed to **Amazon RDS (MySQL)** via `SQLAlchemy` and `pymysql` as the primary destination.
- If RDS is unavailable or the insert fails, the script automatically **falls back to AWS Glue**, registering the dataset schema and S3 location in the Glue Data Catalog.
- The pipeline runs inside a **Docker container**, making it portable and environment-independent.
- All configuration is passed via **environment variables**, keeping credentials secure and the image reusable.


##  Author

**Prerana Lambhate**  
Cloud & DevOps Learner

📧 Email: preranalambhate@gmail.com  
🔗 LinkedIn: https://in.linkedin.com/in/prerana-lambhate-    
🌐 Portfolio: https://www.techprerana.cloud  
✍️ Medium: https://medium.com/@preranalambhate