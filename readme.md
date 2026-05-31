# ETL Pipeline Project using Python and Airflow

## 📌 Project Overview

This project is a mini ETL (Extract, Transform, Load) pipeline built using Python, Pandas, and Apache Airflow.

The pipeline:
- Extracts data from CSV files and API sources
- Transforms data using pandas
- Handles null values and duplicates
- Saves cleaned output files
- Automates execution using Airflow DAGs

---

## 🛠️ Technologies Used

- Python
- Pandas
- Apache Airflow
- JSON
- REST API
- Linux / WSL
- Logging
- CSV Processing

---

## 📂 Project Structure

```plaintext
ProjectCode/
│
├── input.py
├── transform.py
├── output.py
├── etl_pipeline.py
├── config.json
├── logs/
├── output/
└── data/
```

---

## ⚙️ ETL Workflow

### 1️⃣ Extract
- Read multiple CSV files
- Fetch API data

### 2️⃣ Transform
- Remove duplicates
- Handle null values
- Perform aggregations
- Standardize columns

### 3️⃣ Load
- Save processed output CSV files

---

## 🔄 Airflow Integration

The ETL process is orchestrated using Apache Airflow.

### DAG Tasks:
- load_data
- transform_data
- save_data

### Features:
- Task dependency management
- Logging
- Retry handling
- Scheduling

---

## 🚀 How to Run the Project

### Step 1: Activate Virtual Environment

```bash
source airflow311_env/bin/activate
```

### Step 2: Start Airflow

```bash
airflow standalone
```

### Step 3: Trigger DAG

Open Airflow UI:
```plaintext
http://localhost:8080
```

Trigger:
```plaintext
etl_pipeline_dag
```

---

## 🧠 Challenges Faced

### XCom Serialization Issue

Initially, pandas DataFrames were passed between Airflow tasks using XCom.

This caused failure because:
- DataFrames are not JSON serializable.

### Solution
- Intermediate transformed data was stored as CSV files.
- File paths were passed between tasks instead.

---

## 📈 Future Improvements

- Add database integration
- Add cloud storage
- Add Azure Data Factory pipeline
- Add monitoring and alerts
- Dockerize the project

---

## 👨‍💻 Author

Tiyasa