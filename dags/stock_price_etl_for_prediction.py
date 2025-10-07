from __future__ import annotations

import pendulum
from airflow.models.dag import DAG
from airflow.decorators import task
from airflow.models import Variable
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
import requests
from datetime import datetime, timedelta

DAG_ID = "stock_price_etl_90_calendar_days"

with DAG(
    dag_id=DAG_ID,
    start_date=pendulum.datetime(2025, 10, 6, tz="UTC"),
    schedule="0 8 * * *",  # Daily at 8:00 AM UTC
    catchup=False,
    tags=["stocks", "etl", "snowflake"],
    doc_md="""
    ### Stock Price ETL DAG (90 Calendar Days)
    This DAG extracts historical stock prices from Alpha Vantage, transforms the data to
    include only records within the last 90 calendar days, and loads it into Snowflake.
    """,
) as dag:

    @task
    def extract(symbol: str) -> dict:
        """
        Extracts a full historical dataset from the Alpha Vantage API to ensure
        the last 90 calendar days are available.
        """
        print(f"Extracting data for symbol: {symbol}")
        try:
            api_key = Variable.get("alpha_vantage_api_key")
        except KeyError:
            raise ValueError("Airflow Variable 'alpha_vantage_api_key' not found.")

        # --- CHANGED: Using outputsize=full to get more historical data ---
        url = (
            "https://www.alphavantage.co/query"
            f"?function=TIME_SERIES_DAILY&symbol={symbol}"
            f"&outputsize=full&apikey={api_key}"
        )
        r = requests.get(url, timeout=120) # Increased timeout for larger payload
        r.raise_for_status()
        js = r.json()

        if "Error Message" in js:
            raise ValueError(f"Alpha Vantage API Error: {js['Error Message']}")

        time_series = js.get("Time Series (Daily)")
        if not time_series:
            raise ValueError("API response did not contain 'Time Series (Daily)' data.")

        return time_series

    @task
    def transform(data: dict, symbol: str) -> list[dict]:
        """
        Filters the raw data to include only records from the last 90 calendar days
        and transforms it into a clean list of dictionaries.
        """
        if not data:
            return []

        # --- CHANGED: Logic to filter by calendar days ---
        end_date = datetime.utcnow().date()
        start_date = end_date - timedelta(days=90)
        
        print(f"Filtering data between {start_date} and {end_date}.")

        filtered_items = []
        for date_str, values in data.items():
            trade_date = datetime.strptime(date_str, "%Y-%m-%d").date()
            if start_date <= trade_date <= end_date:
                filtered_items.append((date_str, values))

        clean_rows = []
        for date_str, values in filtered_items:
            clean_rows.append({
                "symbol": symbol,
                "price_date": date_str,
                "open": float(values["1. open"]),
                "high": float(values["2. high"]),
                "low": float(values["3. low"]),
                "close": float(values["4. close"]),
                "volume": int(values["5. volume"]),
            })
        
        print(f"Transformed {len(clean_rows)} records for symbol {symbol} within the last 90 calendar days.")
        return clean_rows

    @task
    def load(rows: list[dict], symbol: str):
        """
        Loads data into Snowflake using a full refresh (delete and insert)
        for the given stock symbol.
        """
        if not rows:
            return "No data to load. Skipping."

        hook = SnowflakeHook(snowflake_conn_id="snowflake_conn")
        
        ddl_sql = """
            CREATE TABLE IF NOT EXISTS RAW.STOCK_PRICES (
                SYMBOL     VARCHAR(20) NOT NULL,
                PRICE_DATE DATE        NOT NULL,
                OPEN       NUMBER(18,4),
                HIGH       NUMBER(18,4),
                LOW        NUMBER(18,4),
                CLOSE      NUMBER(18,4),
                VOLUME     NUMBER(38,0),
                CONSTRAINT PK_STOCK_PRICES PRIMARY KEY (SYMBOL, PRICE_DATE)
            )
        """
        delete_sql = "DELETE FROM RAW.STOCK_PRICES WHERE SYMBOL = %s"
        insert_sql = """
            INSERT INTO RAW.STOCK_PRICES
            (SYMBOL, PRICE_DATE, OPEN, HIGH, LOW, CLOSE, VOLUME)
            VALUES (%(symbol)s, %(price_date)s, %(open)s, %(high)s, %(low)s,
                    %(close)s, %(volume)s)
        """

        with hook.get_conn() as conn:
            with conn.cursor() as cur:
                try:
                    cur.execute("BEGIN;")
                    cur.execute("CREATE SCHEMA IF NOT EXISTS RAW;")
                    cur.execute(ddl_sql)
                    cur.execute(delete_sql, (symbol,))
                    cur.executemany(insert_sql, rows)
                    cur.execute("COMMIT;")
                    return f"Successfully loaded {len(rows)} rows for symbol {symbol}."
                except Exception as e:
                    cur.execute("ROLLBACK;")
                    raise e

    # --- Define the DAG's flow ---
    stock_symbol = "AAPL"
    raw_data = extract(stock_symbol)
    transformed_data = transform(raw_data, stock_symbol)
    load(transformed_data, stock_symbol)