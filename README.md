# Airflow ETL Pipeline for Stock Data

This project contains an Airflow DAG that performs a daily ETL (Extract, Transform, Load) process to fetch stock market data and load it into a Snowflake data warehouse.

## Description

The pipeline automates the following steps:
1.  **Extract**: Fetches daily stock price history for a specific symbol (AAPL) from the Alpha Vantage API.
2.  **Transform**: Filters the data to include only records from the last 90 calendar days and cleans it for loading.
3.  **Load**: Connects to Snowflake and loads the transformed data into the `RAW.STOCK_PRICES` table using a transactional full-refresh pattern.

## Setup Instructions

To run this DAG, you must configure two items in your Airflow instance:

### 1. Airflow Variable
- **Go to**: `Admin -> Variables`
- **Key**: `alpha_vantage_api_key`
- **Value**: `YOUR_ALPHA_VANTAGE_API_KEY` (ensure this is encrypted)

### 2. Airflow Connection
- **Go to**: `Admin -> Connections`
- **Connection Id**: `snowflake_default`
- **Connection Type**: `Snowflake`
- **Required Fields**:
    - Login (Your Snowflake username)
    - Password
    - Account (Your Snowflake account identifier)
    - Warehouse
    - Database
    - Schema (`RAW`)

## How to Run
1.  Place the DAG file (`final_dag.py`) inside the `dags` folder of your Airflow project.
2.  In the Airflow UI, find the DAG named `stock_etl_full_refresh_dag` and toggle it **On**.
3.  Trigger the DAG manually using the play button or wait for its daily schedule to run.
