import psycopg2
import pandas as pd
from dotenv import load_dotenv
import os
import preprocessing
from logger_config import logger
from decorators import execution_time
from decorators import manage_connection
from decorators import retry
from datetime import datetime
import boto3
from preprocessing import get_data_from_s3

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
    CREATE TABLE IF NOT EXISTS bank_transactions(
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
        start_date TIMESTAMP DEFAULT NOW(),
        end_date TIMESTAMP DEFAULT NULL

    );

    """

    try:
        cursor=conn.cursor()
        cursor.execute(table_structure)
        conn.commit()
        print("Table created succesfully")
        cursor.close()

    except Exception as e:
        print(f"error occured:{e}")
        raise


@execution_time
def insert_data(conn,df):

    """
    insert data
    """

    insert_query= """
    INSERT INTO bank_transactions
        (Transaction_id, account_id, transaction_amount, transaction_date,
        transaction_type, location, device_id, ip_address, merchant_id,
        channel, customer_age, customer_occupation, transaction_duration,
        login_attempts, account_balance, previous_transaction_date,start_date,end_date )
    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,%s)

"""

    for _,row in df.iterrows():

        row_values=(
            row['TransactionID'],
            row['AccountID'],
            row['TransactionAmount'],
            row['TransactionDate'],
            row['TransactionType'],
            row['Location'],
            row['DeviceID'],
            row['IP Address'],
            row['MerchantID'],
            row['Channel'],
            row['CustomerAge'],
            row['CustomerOccupation'],
            row['TransactionDuration'],
            row['LoginAttempts'],
            row['AccountBalance'],
            row['PreviousTransactionDate']
        )

        try:

            cursor=conn.cursor()
            id=row_values[0]

            query="""
                  select *
                  from bank_transactions
                  where Transaction_id=%s
                  and end_date is NULL
                  """

            cursor.execute(query,(id,))
            existing_row_DB=cursor.fetchone()

            if existing_row_DB is None:
                logger.info(f"inserted{id}")
                cursor.execute(insert_query,row_values + (datetime.now(), None))

            else:

                existing_business_values = tuple(
                round(float(x),2) if str(x).replace('.','',1).isdigit() else str(x)
                for x in existing_row_DB[1:17]
            )

                incoming_values = tuple(
                round(float(x),2) if str(x).replace('.','',1).isdigit() else str(x)
                for x in row_values
)

                if existing_business_values != incoming_values:

                    print(existing_business_values)
                    print(incoming_values)

                    #CASE 2: HISTORY PRESERVATION | SCD TYPE 2
                    #--------------------------------------------------
                    logger.info(f"History Preservation {id}")

                    query2="""
                           update bank_transactions
                           set end_date=NOW()
                           where Transaction_id=%s and end_date is NULL

                           """
                    cursor.execute(query2,(id,))

                    cursor.execute(insert_query,row_values+(datetime.now(),None))

                else:
                    logger.info(f"skipped:{id}")

            conn.commit()
            logger.info(f"insertion fo {id} successfull")


        except Exception as e:
            print(f" error:{e}")
            conn.rollback()
            raise

        finally:
            cursor.close()

@execution_time
def run_qa_checks(conn):
    """
    Run basic QA checks on the loaded data
    """
    try:
        cursor = conn.cursor()

        # Row count
        cursor.execute("SELECT COUNT(*) FROM bank_transactions;")
        row_count = cursor.fetchone()[0]
        print(f"\nTotal rows in database: {row_count}")

        # Duplicate active PKs (there should be none after SCD-2)
        print("\nDuplicate active transaction_id check")
        cursor.execute("""
            SELECT transaction_id
            FROM bank_transactions
            WHERE end_date IS NULL
            GROUP BY transaction_id
            HAVING COUNT(*) > 1;
        """)

        duplicate_keys=list(cursor.fetchall())
        print(f"duplicate key list {duplicate_keys}")
        cursor.execute("""
        SELECT transaction_id
        FROM bank_transactions
        WHERE customer_age < 18

        """)

        print(f"illegal age{cursor.fetchall()}")
        cursor.execute("""
            SELECT transaction_id
            FROM bank_transactions
            WHERE account_balance < 0;
                       """)
        print(f"negative balance list{cursor.fetchall()}")
        cursor.close()
    except Exception as e:
        print(f"Error running QA checks: {e}")
        raise

def raw_to_archive(key):
    s3=boto3.client("s3")
    copy_source={
         "Bucket": os.getenv("S3_BUCKET"),
         "Key": key
     }

    s3.copy_object(
        CopySource=copy_source,
        Bucket=os.getenv("S3_BUCKET"),
        Key = key.replace("raw/", "archive/")

    )
    print("copied to archive")
    s3.delete_object(
        Bucket=os.getenv("S3_BUCKET"),
        Key=key
    )
    print(" deleted raw")


def list_objects_in_s3():

    s3 = boto3.client("s3")

    response = s3.list_objects_v2(
        Bucket=os.getenv("S3_BUCKET"),
        Prefix="raw/"
    )

    list_of_files = []

    if "Contents" not in response:
        return []

    for obj in response["Contents"]:

        key = obj["Key"]

        # Ignore folder markers
        if key.endswith("/"):
            continue

        # Only process csv files
        if key.endswith(".csv"):
            list_of_files.append(key)

    return list_of_files



@manage_connection(get_db_connections)
def main(conn):
    """
    Main ETL pipeline
    """

    logger.info("ETL started")

    list_of_files = list_objects_in_s3()

    print(f"Files found: {list_of_files}")

    if not list_of_files:
        print("No files found in raw folder")
        return

    # Create table only once
    print("\n=== Step 1: Create Table ===")
    create_table(conn)

    for key in list_of_files:

        print(f"\nProcessing file: {key}")

        try:

            # Fetch file from S3
            raw_data = preprocessing.get_data_from_s3(key)
            logger.info(f"Fetched {key} from S3")

            # Skip empty files
            if raw_data.getvalue().strip() == "":
                print(f"Skipping empty file: {key}")
                continue

            # Preprocess
            df = preprocessing.load_and_clean_data(raw_data)
            logger.info("Preprocessing completed")

            # Load
            print("\n=== Step 2: Load Data ===")
            insert_data(conn, df)

            # QA
            print("\n=== Step 3: QA Checks ===")
            run_qa_checks(conn)

            # Archive
            print("\n=== Step 4: Archive File ===")
            raw_to_archive(key)

            print(f"Successfully processed: {key}")

        except Exception as e:

            print(f"Failed processing {key}: {e}")
            logger.error(f"Failed processing {key}: {e}")

    print("\nETL Pipeline completed successfully!")
if __name__ == "__main__":
    main()
