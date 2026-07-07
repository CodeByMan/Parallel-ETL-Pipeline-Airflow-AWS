<div align="center">

<h1>🌦️ Parallel ETL Pipeline with Airflow and AWS</h1>

<p>
<b>Cloud-based parallel ETL pipeline using Apache Airflow, OpenWeather API, Amazon S3, AWS RDS PostgreSQL, and Python for weather and city data integration.</b>
</p>

<p>
<img src="https://img.shields.io/badge/Apache%20Airflow-Orchestration-blue">
<img src="https://img.shields.io/badge/AWS%20EC2-Compute-orange">
<img src="https://img.shields.io/badge/Amazon%20S3-Storage-green">
<img src="https://img.shields.io/badge/AWS%20RDS-PostgreSQL-336791">
<img src="https://img.shields.io/badge/OpenWeather-API-yellow">
<img src="https://img.shields.io/badge/Python-Pandas-blue">
</p>

</div>

---

## 📌 Project Overview

This project demonstrates a parallel ETL pipeline built with **Apache Airflow** on **AWS EC2**.

The pipeline extracts real-time weather data from the **OpenWeather API**, imports city lookup data from **Amazon S3** into **AWS RDS PostgreSQL**, transforms the weather response using **Python and Pandas**, joins both datasets in PostgreSQL, and exports the final joined dataset back to **Amazon S3**.

The workflow is designed with parallel Airflow task execution to improve runtime and demonstrate production-style orchestration.

---

## 🎯 Objectives

- Build a cloud-hosted ETL pipeline using Apache Airflow
- Fetch real-time weather data from OpenWeather API
- Load supporting city data from Amazon S3 into PostgreSQL
- Transform JSON API responses into structured tabular data
- Execute independent tasks in parallel using Airflow TaskGroup
- Join weather data with city lookup data inside PostgreSQL
- Export final joined data back to Amazon S3
- Document AWS IAM, RDS, S3, and Airflow setup steps

---

## 🏗️ Architecture Diagram

<p align="center">
<img src="img/Project%20Architecture.png" alt="Project Architecture" width="900"/>
</p>

---

## 🔄 Airflow DAG Workflow

<p align="center">
<img src="img/DAG%20Workflow.png" alt="Airflow DAG Workflow" width="900"/>
</p>

---

## 📊 Output Preview

<p align="center">
<img src="img/graph1.png" alt="Pipeline Output Preview" width="900"/>
</p>

---

## 🔁 Pipeline Workflow

```text
                    ┌──────────────────────┐
                    │   Apache Airflow      │
                    │      on AWS EC2       │
                    └───────────┬──────────┘
                                │
                ┌───────────────┴───────────────┐
                │                               │
                ▼                               ▼
      OpenWeather API                    Amazon S3
      Weather JSON                       us_city.csv
                │                               │
                ▼                               ▼
      Python Transform                  RDS aws_s3 Import
      Pandas CSV                        city_look_up Table
                │                               │
                ▼                               ▼
      weather_data Table        ─────►  PostgreSQL Join
                                                │
                                                ▼
                                joined_weather_data CSV
                                                │
                                                ▼
                                           Amazon S3
```

---

## 📁 Project Structure

```text
parallel-etl-pipeline/
│
├── datasets/
│   ├── joined_weather_data_02112024135854.csv
│   └── us_city.csv
│
├── img/
│   ├── DAG Workflow.png
│   ├── Project Architecture.png
│   └── graph1.png
│
├── weatherapi_dag.py
├── commands.txt
├── policy.txt
├── README.md
├── LICENSE
└── .gitignore
```

---

## 🧩 Main DAG File

```text
weatherapi_dag.py
```

The DAG performs the complete ETL process.

### Main Airflow Components

| Component | Purpose |
|---|---|
| `DAG` | Defines the workflow schedule |
| `TaskGroup` | Groups parallel extraction/loading tasks |
| `HttpSensor` | Checks OpenWeather API availability |
| `HttpOperator` | Extracts weather data from API |
| `PythonOperator` | Transforms API response and exports data |
| `SQLExecuteQueryOperator` | Creates tables, imports S3 data, joins datasets |
| `PostgresHook` | Loads transformed weather CSV into PostgreSQL |

---

## ⚙️ Airflow Task Flow

```text
tsk_start_pipeline
        │
        ▼
group_a
        │
        ├── Create city lookup table
        ├── Truncate city lookup table
        ├── Import city CSV from S3 to PostgreSQL
        │
        ├── Create weather table
        ├── Check OpenWeather API
        ├── Extract Houston weather data
        ├── Transform weather data
        └── Load weather data to PostgreSQL
        │
        ▼
task_join_data
        │
        ▼
task_load_joined_data
        │
        ▼
task_end_pipeline
```

---

## 🗃️ Data Sources

### 1. OpenWeather API

Provides real-time weather data for Houston.

Example fields extracted:

| Field | Description |
|---|---|
| `city` | City name |
| `description` | Weather condition |
| `temperature_farenheit` | Temperature in Fahrenheit |
| `feels_like_farenheit` | Feels-like temperature |
| `pressure` | Atmospheric pressure |
| `humidity` | Humidity percentage |
| `wind_speed` | Wind speed |
| `time_of_record` | Weather record timestamp |
| `sunrise_local_time` | Local sunrise time |
| `sunset_local_time` | Local sunset time |

---

### 2. City Lookup Dataset

```text
datasets/us_city.csv
```

Contains city-level lookup data.

Example fields:

| Field | Description |
|---|---|
| `city` | City name |
| `state` | US state |
| `census_2020` | 2020 census population |
| `land_area_sq_mile_2020` | Land area in square miles |

---

## 🐘 PostgreSQL Tables

### `city_look_up`

Stores city metadata loaded from S3.

### `weather_data`

Stores transformed weather records.

### Joined Output

The final query joins weather data with city metadata:

```sql
SELECT 
    w.city,
    description,
    temperature_farenheit,
    feels_like_farenheit,
    minimun_temp_farenheit,
    maximum_temp_farenheit,
    pressure,
    humidity,
    wind_speed,
    time_of_record,
    sunrise_local_time,
    sunset_local_time,
    state,
    census_2020,
    land_area_sq_mile_2020
FROM weather_data w
INNER JOIN city_look_up c
    ON w.city = c.city;
```

---

## ☁️ AWS Services Used

| AWS Service | Purpose |
|---|---|
| AWS EC2 | Hosts Apache Airflow |
| Amazon S3 | Stores city dataset and final joined CSV |
| AWS RDS PostgreSQL | Stores and joins pipeline data |
| AWS IAM | Controls RDS-to-S3 access permissions |

---

## 🔐 AWS IAM Policy

The project includes:

```text
policy.txt
```

This file documents IAM policy and role creation for allowing PostgreSQL RDS to import files from S3 using the `aws_s3` extension.

> Before publishing to GitHub, replace real AWS account IDs, role names, bucket names, and DB identifiers with placeholders.

---

## 🚀 How to Run

### 1. Clone the repository

```bash
git clone https://github.com/CodeByMan/Parallel-ETL-Pipeline-Airflow-AWS.git
cd Parallel-ETL-Pipeline-Airflow-AWS
```

---

### 2. Install dependencies on EC2

Use the provided command reference:

```text
commands.txt
```

Core packages include:

```bash
sudo apt update
sudo apt install python3-pip
sudo apt install python3.10-venv
python3 -m venv airflow_venv
source airflow_venv/bin/activate
pip install pandas
pip install apache-airflow
pip install apache-airflow-providers-postgres
pip install apache-airflow-providers-http
pip install awscli
```

---

### 3. Configure AWS CLI

```bash
aws configure
```

---

### 4. Configure PostgreSQL RDS

Connect to RDS PostgreSQL and enable the S3 extension:

```sql
CREATE EXTENSION aws_s3 CASCADE;
```

Attach the IAM role to the RDS instance for S3 import access.

---

### 5. Configure Airflow Connections

Create these Airflow connections:

| Connection ID | Type | Purpose |
|---|---|---|
| `postgres_conn` | PostgreSQL | Connects Airflow to AWS RDS PostgreSQL |
| `weathermap_api` | HTTP | Connects Airflow to OpenWeather API |

---

### 6. Update placeholders

Before running the DAG, update these placeholders in `weatherapi_dag.py`:

```text
<app_id>
<s3_bucket>
<reagion>
```

Recommended corrected names:

```text
<OPENWEATHER_API_KEY>
<S3_BUCKET_NAME>
<AWS_REGION>
```

---

### 7. Run Airflow DAG

Place the DAG file in the Airflow DAGs folder:

```bash
cp weatherapi_dag.py ~/airflow/dags/
```

Start Airflow and trigger:

```text
weather_dag_2
```

---

## 📦 Output

Final joined data is written to S3 using this pattern:

```text
joined_weather_data_<timestamp>.csv
```

Example included in the project:

```text
datasets/joined_weather_data_02112024135854.csv
```

---

## ⚠️ Important Fixes Before GitHub Push

Before publishing, check and sanitize:

### 1. Replace real AWS values

Files that may contain real AWS identifiers:

```text
commands.txt
policy.txt
weatherapi_dag.py
```

Replace values such as:

```text
AWS account ID
RDS endpoint
RDS instance identifier
IAM role ARN
IAM policy ARN
S3 bucket name
OpenWeather API key
```

Use placeholders instead:

```text
<AWS_ACCOUNT_ID>
<RDS_ENDPOINT>
<RDS_INSTANCE_IDENTIFIER>
<IAM_ROLE_ARN>
<S3_BUCKET_NAME>
<OPENWEATHER_API_KEY>
```

---

### 2. Fix placeholder typo

In `weatherapi_dag.py`, this placeholder is misspelled:

```text
<reagion>
```

Use:

```text
<AWS_REGION>
```

---

### 3. Consider renaming DAG for clarity

Current DAG ID:

```text
weather_dag_2
```

Recommended DAG ID:

```text
parallel_weather_s3_pipeline
```

---

### 4. Check column spelling

The project uses:

```text
temperature_farenheit
minimun_temp_farenheit
```

Recommended spellings for production polish:

```text
temperature_fahrenheit
minimum_temp_fahrenheit
```

If you already have database tables created with the current names, update SQL and code together.

---

## 🛠️ Technologies Used

| Technology | Purpose |
|---|---|
| Apache Airflow | Workflow orchestration |
| AWS EC2 | Airflow hosting |
| Amazon S3 | Input and output file storage |
| AWS RDS PostgreSQL | Database processing and joins |
| OpenWeather API | Real-time weather data source |
| Python | Pipeline programming |
| Pandas | Data transformation |
| PostgreSQL `aws_s3` Extension | S3-to-RDS import |
| AWS IAM | Secure service permissions |

---

## 📌 Key Learning Outcomes

- Building parallel Airflow DAGs
- Using TaskGroups for workflow organization
- Integrating APIs with Airflow HTTP operators
- Loading S3 CSV files into RDS PostgreSQL
- Transforming API responses with Python
- Joining cloud and API datasets
- Exporting processed data back to S3
- Managing AWS IAM permissions for RDS and S3

---

## 👤 Author

**Muhammad Ali Nawaz**  
Cloud Data Engineer

---

## 📄 License

This project is licensed under the [MIT License](LICENSE).

---

<p align="center">
<b>⭐ If you found this project useful, consider giving it a star!</b>
</p>
