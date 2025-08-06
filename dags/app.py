"""
DAG: fetch_and_store_most_active_stocks
1) Extract – scrape Yahoo Finance “Most Active” table (top-30)
2) Transform – clean & cast numeric fields
3) Load – create table (if not exists) and insert rows into Postgres
"""

from datetime import datetime, timedelta
from airflow import DAG
import requests, re
import pandas as pd
from bs4 import BeautifulSoup
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

# ---------- 1. EXTRACT + TRANSFORM ----------
YA_URL = (
    "https://finance.yahoo.com/markets/stocks/most-active/?guccounter=1"
)  # keeps query param so the HTML table loads

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 12_3_1) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/115 Safari/537.36"
    )
}

NUMERIC_CLEAN = re.compile(r"[+,]%")  # remove commas / pluses / percent signs


def fetch_most_active_stocks(ti, limit: int = 30):
    resp = requests.get(YA_URL, headers=HEADERS, timeout=30)
    resp.raise_for_status()

    soup = BeautifulSoup(resp.text, "html.parser")
    # Yahoo renders the table server-side – look for rows under <tbody>
    rows = soup.select("table tbody tr")[:limit]

    records = []
    for row in rows:
        cells = row.find_all("td")
        if len(cells) < 9:
            continue  # skip malformed rows

        (
            symbol,
            name,
            price,
            change,
            change_pct,
            volume,
            avg_vol,
            mkt_cap,
            pe_ratio,
        ) = [c.get_text(strip=True) for c in cells[:9]]

        # simple numeric cleaning helpers
        def to_float(val):
            try:
                return float(NUMERIC_CLEAN.sub("", val))
            except ValueError:
                return None

        def to_int(val):
            try:
                return int(NUMERIC_CLEAN.sub("", val))
            except ValueError:
                return None

        records.append(
            {
                "symbol": symbol,
                "name": name,
                "price": to_float(price),
                "change": to_float(change),
                "change_pct": to_float(change_pct),
                "volume": to_int(volume),
                "avg_volume_3m": to_int(avg_vol),
                "market_cap": mkt_cap,  # leave raw (e.g. “123.4B”)
                "pe_ratio": to_float(pe_ratio),
            }
        )

    df = pd.DataFrame(records)
    ti.xcom_push(key="stock_data", value=df.to_dict("records"))


# ---------- 2. LOAD INTO POSTGRES ----------
def insert_stock_data(ti):
    rows = ti.xcom_pull(key="stock_data", task_ids="fetch_stock_data")
    if not rows:
        raise ValueError("No stock data pulled from XCom")

    hook = PostgresHook(postgres_conn_id="stocks_connection")
    insert_sql = """
        INSERT INTO most_active_stocks
        (symbol, name, price, change, change_pct, volume,
         avg_volume_3m, market_cap, pe_ratio, ingested_at)
        VALUES (%(symbol)s, %(name)s, %(price)s, %(change)s, %(change_pct)s,
                %(volume)s, %(avg_volume_3m)s, %(market_cap)s, %(pe_ratio)s,
                NOW())
        ON CONFLICT (symbol) DO UPDATE SET
          price          = EXCLUDED.price,
          change         = EXCLUDED.change,
          change_pct     = EXCLUDED.change_pct,
          volume         = EXCLUDED.volume,
          avg_volume_3m  = EXCLUDED.avg_volume_3m,
          market_cap     = EXCLUDED.market_cap,
          pe_ratio       = EXCLUDED.pe_ratio,
          ingested_at    = NOW();
    """
    hook.run(insert_sql, parameters=rows, autocommit=True)


# ---------- 3. DAG DEFINITION ----------
default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "start_date": datetime(2024, 6, 20),
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

dag = DAG(
    "fetch_and_store_most_active_stocks",
    default_args=default_args,
    schedule_interval=timedelta(days=1),
    catchup=False,
)

# ---------- 4. TASKS ----------
fetch_stock_data = PythonOperator(
    task_id="fetch_stock_data",
    python_callable=fetch_most_active_stocks,
    op_kwargs={"limit": 30},
    dag=dag,
)

create_table = PostgresOperator(
    task_id="create_stocks_table",
    postgres_conn_id="stocks_connection",
    sql="""
        CREATE TABLE IF NOT EXISTS most_active_stocks (
            symbol          TEXT PRIMARY KEY,
            name            TEXT,
            price           NUMERIC,
            change          NUMERIC,
            change_pct      NUMERIC,
            volume          BIGINT,
            avg_volume_3m   BIGINT,
            market_cap      TEXT,
            pe_ratio        NUMERIC,
            ingested_at     TIMESTAMP DEFAULT NOW()
        );
    """,
    dag=dag,
)

load_stock_data = PythonOperator(
    task_id="insert_stock_data",
    python_callable=insert_stock_data,
    dag=dag,
)

# ---------- 5. DEPENDENCIES ----------
fetch_stock_data >> create_table >> load_stock_data
