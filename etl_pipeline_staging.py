#same table as rowbyrow but renamed to bank_transactions_scd2 so both scripts
#can run against the same db without clashing

import psycopg2
import pandas as pd
from dotenv import load_dotenv
import os
from preprocessing import load_and_clean_data
from logger_config import logger
from decorators import execution_time
from decorators import manage_connection
from decorators import retry
from datetime import datetime
load_dotenv()


@execution_time
@retry(3)
def get_db_connections():
    """
    Connect to PostgreSQL database
    """

    try:

        conn=psycopg2.connect(
            host=os.getenv('DB_HOST','localhost'),
            user=os.getenv('DB_USER','postgres'),
            database=os.getenv('DB_NAME','postgres'),
            port=os.getenv('DB_PORT','5432'),
            password=os.getenv('DB_PASSWORD','')

        )

        print("connection to postgresSQL successful")
        return conn

    except Exception as e:
        print(f"Error connecting to database: {e}")
        raise


@execution_time
@retry(3)
def create_table(conn):

    """
    Create database table
    """
    table_structure="""
    CREATE TABLE IF NOT EXISTS bank_transactions_scd2(
        row_id SERIAL PRIMARY KEY,
        transaction_id VARCHAR(50) ,
        account_id VARCHAR(50),
        transaction_amount DECIMAL(15, 2),
        transaction_date TIMESTAMP,
        transaction_type VARCHAR(50),
        location VARCHAR(100),
        device_id VARCHAR(50),
        ip_address VARCHAR(50),
        merchant_id VARCHAR(50),
        channel VARCHAR(50),
        customer_age INTEGER,
        customer_occupation VARCHAR(100),
        transaction_duration INTEGER,
        login_attempts INTEGER,
        account_balance DECIMAL(15, 2),
        previous_transaction_date TIMESTAMP,
        row_hash VARCHAR(32),                      -- MD5 hash of business columns
        start_date TIMESTAMP DEFAULT NOW(),
        end_date TIMESTAMP DEFAULT NULL

    );

    """

    # Staging table mirrors main table (no SCD cols needed)
    staging_structure = """
    CREATE TABLE IF NOT EXISTS bank_transactions_scd2_staging(
        transaction_id VARCHAR(50),
        account_id VARCHAR(50),
        transaction_amount DECIMAL(15, 2),
        transaction_date TIMESTAMP,
        transaction_type VARCHAR(50),
        location VARCHAR(100),
        device_id VARCHAR(50),
        ip_address VARCHAR(50),
        merchant_id VARCHAR(50),
        channel VARCHAR(50),
        customer_age INTEGER,
        customer_occupation VARCHAR(100),
        transaction_duration INTEGER,
        login_attempts INTEGER,
        account_balance DECIMAL(15, 2),
        previous_transaction_date TIMESTAMP,
        row_hash VARCHAR(32)
    );
    """

    try:
        cursor=conn.cursor()
        cursor.execute(table_structure)
        cursor.execute(staging_structure)
        conn.commit()
        print("Table created succesfully")
        cursor.close()

    except Exception as e:
        print(f"error occured:{e}")
        raise


@execution_time
def load_staging(conn, df):
    """
    Truncate staging table and bulk-load the incoming dataframe into it.
    A stable MD5 hash is computed per row over all business columns.
    """

    # Hash is computed from a canonical pipe-delimited string of business columns
    def compute_hash(row):
        parts = [
            str(row['TransactionID']),
            str(row['AccountID']),
            str(round(float(row['TransactionAmount']), 2)),
            str(row['TransactionDate']),
            str(row['TransactionType']),
            str(row['Location']),
            str(row['DeviceID']),
            str(row['IP Address']),
            str(row['MerchantID']),
            str(row['Channel']),
            str(row['CustomerAge']),
            str(row['CustomerOccupation']),
            str(row['TransactionDuration']),
            str(row['LoginAttempts']),
            str(round(float(row['AccountBalance']), 2)),
            str(row['PreviousTransactionDate']),
        ]
        import hashlib
        return hashlib.md5('|'.join(parts).encode()).hexdigest()

    df = df.copy()
    df['row_hash'] = df.apply(compute_hash, axis=1)

    insert_staging = """
        INSERT INTO bank_transactions_scd2_staging (
            transaction_id, account_id, transaction_amount, transaction_date,
            transaction_type, location, device_id, ip_address, merchant_id,
            channel, customer_age, customer_occupation, transaction_duration,
            login_attempts, account_balance, previous_transaction_date, row_hash
        ) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
    """

    try:
        cursor = conn.cursor()
        cursor.execute("TRUNCATE TABLE bank_transactions_scd2_staging;")

        rows = [
            (
                row['TransactionID'], row['AccountID'], row['TransactionAmount'],
                row['TransactionDate'], row['TransactionType'], row['Location'],
                row['DeviceID'], row['IP Address'], row['MerchantID'], row['Channel'],
                row['CustomerAge'], row['CustomerOccupation'], row['TransactionDuration'],
                row['LoginAttempts'], row['AccountBalance'], row['PreviousTransactionDate'],
                row['row_hash']
            )
            for _, row in df.iterrows()
        ]

        cursor.executemany(insert_staging, rows)
        conn.commit()
        print(f"Staging loaded with {len(rows)} rows")
        cursor.close()

    except Exception as e:
        print(f"Staging load error: {e}")
        conn.rollback()
        raise


@execution_time
def insert_data(conn, df):
    """
    SCD Type-2 merge from staging → bank_transactions_scd2.

    1. Load staging table.
    2. Expire active rows whose hash changed  (set end_date = NOW()).
    3. Insert new rows for:
       - brand-new transaction_ids
       - transaction_ids whose hash changed (new version)
    """

    load_staging(conn, df)

    # Step 2 – expire changed rows
    expire_query = """
        UPDATE bank_transactions_scd2 t
        SET    end_date = NOW()
        FROM   bank_transactions_scd2_staging s
        WHERE  t.transaction_id = s.transaction_id
          AND  t.end_date IS NULL
          AND  t.row_hash <> s.row_hash;
    """

    # Step 3 – insert new / changed rows
    # A row qualifies when there is no active record with the same hash
    insert_query = """
        INSERT INTO bank_transactions_scd2 (
            transaction_id, account_id, transaction_amount, transaction_date,
            transaction_type, location, device_id, ip_address, merchant_id,
            channel, customer_age, customer_occupation, transaction_duration,
            login_attempts, account_balance, previous_transaction_date,
            row_hash, start_date, end_date
        )
        SELECT
            s.transaction_id, s.account_id, s.transaction_amount, s.transaction_date,
            s.transaction_type, s.location, s.device_id, s.ip_address, s.merchant_id,
            s.channel, s.customer_age, s.customer_occupation, s.transaction_duration,
            s.login_attempts, s.account_balance, s.previous_transaction_date,
            s.row_hash, NOW(), NULL
        FROM bank_transactions_scd2_staging s
        WHERE NOT EXISTS (
            SELECT 1
            FROM   bank_transactions_scd2 t
            WHERE  t.transaction_id = s.transaction_id
              AND  t.end_date IS NULL          -- active record
              AND  t.row_hash = s.row_hash     -- same hash = no change
        );
    """

    try:
        cursor = conn.cursor()

        cursor.execute(expire_query)
        expired = cursor.rowcount
        logger.info(f"Expired {expired} changed rows")

        cursor.execute(insert_query)
        inserted = cursor.rowcount
        logger.info(f"Inserted {inserted} new/changed rows")

        conn.commit()
        cursor.close()

    except Exception as e:
        print(f"SCD merge error: {e}")
        conn.rollback()
        raise


@execution_time
def run_qa_checks(conn):
    """
    Run basic QA checks on the loaded data
    """
    try:
        cursor = conn.cursor()

        # Row count
        cursor.execute("SELECT COUNT(*) FROM bank_transactions_scd2;")
        row_count = cursor.fetchone()[0]
        print(f"\nTotal rows in database: {row_count}")

        # Duplicate active PKs (there should be none after SCD-2)
        print("\nDuplicate active transaction_id check")
        cursor.execute("""
            SELECT transaction_id, COUNT(*)
            FROM   bank_transactions_scd2
            WHERE  end_date IS NULL
            GROUP  BY transaction_id
            HAVING COUNT(*) > 1;
        """)
        duplicate_keys = list(cursor.fetchall())
        print(f"Duplicate active keys: {duplicate_keys}")

        cursor.execute("""
        SELECT transaction_id
        FROM bank_transactions_scd2
        WHERE customer_age < 18

        """)
        print(f"illegal age{cursor.fetchall()}")

        cursor.execute("""
            SELECT transaction_id
            FROM bank_transactions_scd2
            WHERE account_balance < 0;
                       """)
        print(f"negative balance list{cursor.fetchall()}")
        cursor.close()
    except Exception as e:
        print(f"Error running QA checks: {e}")
        raise


@manage_connection(get_db_connections)
def main(conn):
    """
    Main ETL pipeline
    """

    logger.info("ETL started")

    # Step 1
    logger.info("Data preprocessing started...")
    df = load_and_clean_data(
        "bank_transactions_data_2.csv"
    )

    # Step 2
    logger.info("Database connected")

    # Step 3
    print("\n=== Step 3: Create Table ===")
    create_table(conn)

    # Step 4
    print("\n=== Step 4: Load Data ===")
    insert_data(conn, df)

    # Step 5
    print("\n=== Step 5: QA Checks ===")
    run_qa_checks(conn)

    print("\nETL Pipeline completed successfully!")

if __name__ == "__main__":
    main()
