import os
import psycopg2
import pandas as pd
from dotenv import load_dotenv
from psycopg2.extras import execute_values

# --- Load environment variables ---
load_dotenv()

# --- DB connection helper ---
def get_connection():
    return psycopg2.connect(
        host=os.getenv("PGHOST"),
        dbname=os.getenv("PGDATABASE"),
        user=os.getenv("PGUSER"),
        password=os.getenv("PGPASSWORD"),
        port=os.getenv("PGPORT"),
        sslmode="require"
    )

# --- Transform function ---
def transform_customers(df):
    df.columns = [c.lower().replace(" ", "_") for c in df.columns]

    df["first_name"] = df["first_name"].str.strip().str.title()
    df["last_name"] = df["last_name"].str.strip().str.title()
    df["country"] = df["country"].replace({"EE. UU.": "USA"})

    df["zipcode"] = (
        df["zipcode"]
        .astype(str)
        .str.replace(r"\.0$", "", regex=True)
        .replace("nan", None)
    )

    df["full_name"] = df["first_name"] + " " + df["last_name"]
    df.drop_duplicates(subset=["customer_id"], inplace=True)
    df = df.drop(columns=["first_name", "last_name", "email"])

    cols = ["customer_id", "full_name"] + [
        c for c in df.columns if c not in ["customer_id", "full_name"]
    ]
    return df[cols]

# --- Main ETL process ---
def run_etl():
    # 1. Extract
    conn = get_connection()
    raw_df = pd.read_sql("SELECT * FROM public.customersraw;", conn)
    conn.close()

    # 2. Transform
    cleaned_df = transform_customers(raw_df)

    # 3. Load (UPSERT into existing customers)
    values = cleaned_df.values.tolist()  # convert DataFrame to list of lists

    conn = get_connection()
    cur = conn.cursor()

    insert_sql = """
        INSERT INTO customers (customer_id, full_name, country, city, state, segment, zipcode)
        VALUES %s
        ON CONFLICT (customer_id) DO UPDATE
        SET full_name = EXCLUDED.full_name,
            country   = EXCLUDED.country,
            city      = EXCLUDED.city,
            state     = EXCLUDED.state,
            segment   = EXCLUDED.segment,
            zipcode   = EXCLUDED.zipcode;
    """

    execute_values(cur, insert_sql, values)
    conn.commit()
    cur.close()
    conn.close()

    print("✅ ETL completed successfully. Data inserted/updated into customers.")

if __name__ == "__main__":
    run_etl()
