
#####################################################################
# Script_name: csv_to_db_loader.py
#
# Objective:
# Read CSV files, validate and clean the data, and load the
# processed records into PostgreSQL with audit logging.
#
# Created by: Abhijith Shibu
#
# Created on: 16-12-2026
#
# Modified on: 16-12-2026
#
# Modified by: Abhijith Shibu
#####################################################################


# Pseudocode:
# 1. Start the program and initialize the CSV loading process.
# 2. Read database credentials, file paths and validation settings
#    from the configuration file.
# 3. Create the required directories and configure logging.
# 4. Establish a connection to PostgreSQL and initialize the
#    target and audit tables.
# 5. Scan the incoming directory and validate CSV files based
#    on file size and required columns.
# 6. Read valid CSV files and clean, transform and normalize data.
# 7. Handle missing values, standardize data types and dates,
#    and remove duplicate records.
# 8. Calculate net amounts and load cleaned records into PostgreSQL.
# 9. Insert processing details and execution status into the audit table.
# 10. Archive successful files and move invalid files to rejected.
# 11. Record execution results in the log file and terminate.


# ---------------------------------------------------------
# Import required libraries
# ---------------------------------------------------------

import configparser
import logging
import sys
import shutil
from pathlib import Path

import pandas as pd
from sqlalchemy import create_engine, text, URL, bindparam
from datetime import datetime


# ---------------------------------------------------------
# Part A: Configuration, Logging & Schema Initialization
# ---------------------------------------------------------

# ---------------------------------------------------------
# 1. Read configuration
# ---------------------------------------------------------

BASE_DIR = Path(__file__).resolve().parent.parent

config = configparser.ConfigParser()

CONFIG_FILE = BASE_DIR / "config" / "settings.ini"

if not config.read(CONFIG_FILE):
    raise FileNotFoundError("settings.ini file not found")


# Database settings

db_host = config.get("database", "host")
db_port = config.getint("database", "port")
db_name = config.get("database", "dbname")
db_user = config.get("database", "user")
db_password = config.get("database", "password")


# Directory settings

incoming_dir = BASE_DIR / config.get("paths", "incoming_dir")
archive_dir = BASE_DIR / config.get("paths", "archive_dir")
rejected_dir = BASE_DIR / config.get("paths", "rejected_dir")
sql_init_file = BASE_DIR / config.get("paths", "sql_init_file")
log_file = BASE_DIR / config.get("paths", "log_file")

min_file_size_kb = config.getfloat(
    "validation", "min_file_size_kb"
)


# ---------------------------------------------------------
# 2. Create required directories
# ---------------------------------------------------------

for directory in [log_file.parent, archive_dir, rejected_dir]:
    directory.mkdir(parents=True, exist_ok=True)


# ---------------------------------------------------------
# 3. Configure logging
# ---------------------------------------------------------

logger = logging.getLogger("csv_loader")
logger.setLevel(logging.INFO)
logger.handlers.clear()

formatter = logging.Formatter(
    "%(asctime)s | %(levelname)s | %(message)s"
)

file_handler = logging.FileHandler(
    log_file,
    mode="a",
    encoding="utf-8"
)

file_handler.setFormatter(formatter)

console_handler = logging.StreamHandler()
console_handler.setFormatter(formatter)

logger.addHandler(file_handler)
logger.addHandler(console_handler)


# ---------------------------------------------------------
# 4. Create database connection
# ---------------------------------------------------------

database_url = URL.create(
    drivername="postgresql+psycopg2",
    username=db_user,
    password=db_password,
    host=db_host,
    port=db_port,
    database=db_name
)

engine = create_engine(database_url)


# ---------------------------------------------------------
# 5. Initialize database schema
# ---------------------------------------------------------

def initialize_schema():

    logger.info(
        "STEP 4: Connecting to PostgreSQL and initializing database tables."
    )

    sql_file = sql_init_file

    sql_script = sql_file.read_text(encoding="utf-8")

    with engine.begin() as conn:
        conn.exec_driver_sql(sql_script)

    logger.info("Database tables initialized successfully.")

    logger.info("STEP 4 completed successfully.")


# ---------------------------------------------------------
# 6. Insert audit record
# ---------------------------------------------------------

def insert_audit(file_name, file_size, status,
                 rows_read, rows_loaded, remarks):

    query = text("""
        INSERT INTO csv_load_audit
        (file_name, file_size_kb, status,
         rows_read, rows_loaded, remarks)
        VALUES
        (:file_name, :file_size, :status,
         :rows_read, :rows_loaded, :remarks)
    """)

    with engine.begin() as conn:

        conn.execute(query, {
            "file_name": file_name,
            "file_size": file_size,
            "status": status,
            "rows_read": rows_read,
            "rows_loaded": rows_loaded,
            "remarks": remarks
        })


# ---------------------------------------------------------
# Part B: CSV File Validation Gate
# ---------------------------------------------------------

# ---------------------------------------------------------
# 7. Validate CSV file
# ---------------------------------------------------------

def validate_file(file_path):

    logger.info(
        "STEP 5: Validating CSV file: %s",
        file_path.name
    )

    file_size_kb = round(
        file_path.stat().st_size / 1024.0, 2
    )

    # File size validation

    if file_size_kb < min_file_size_kb:

        logger.warning(
            "%s rejected: file size below minimum threshold.",
            file_path.name
        )

        shutil.move(
            str(file_path),
            str(rejected_dir / file_path.name)
        )

        insert_audit(
            file_path.name,
            file_size_kb,
            "REJECTED",
            0,
            0,
            "File size below minimum KB threshold"
        )

        return False

    # Required column validation

    required_columns = [
        "order_id",
        "hcp_name",
        "territory",
        "drug_code",
        "vials_qty",
        "unit_price",
        "rebate_pct",
        "order_date",
        "status"
    ]

    df_columns = pd.read_csv(
        file_path,
        nrows=0
    ).columns.tolist()

    missing_columns = [
        column for column in required_columns
        if column not in df_columns
    ]

    if missing_columns:

        logger.warning(
            "%s rejected: required columns are missing.",
            file_path.name
        )

        shutil.move(
            str(file_path),
            str(rejected_dir / file_path.name)
        )

        insert_audit(
            file_path.name,
            file_size_kb,
            "REJECTED",
            0,
            0,
            "Required columns missing: " + ", ".join(missing_columns)
        )

        return False

    logger.info(
        "STEP 5 completed successfully for %s.",
        file_path.name
    )

    return True


# ---------------------------------------------------------
# Part C: Tabular Cleansing, Transformation & Deduplication
# ---------------------------------------------------------

# ---------------------------------------------------------
# 8. Clean and transform CSV data
# ---------------------------------------------------------

def clean_data(df):

    logger.info(
        "STEP 6 and 7: Cleaning, transforming and normalizing CSV data."
    )

    rows_read = len(df)

    logger.info("Rows read: %s", rows_read)

    # Remove leading and trailing spaces
    # Convert string values to uppercase

    string_columns = [
        "order_id",
        "hcp_name",
        "territory",
        "drug_code",
        "status"
    ]

    for column in string_columns:

        df[column] = df[column].str.strip().str.upper()

        df[column] = df[column].replace("", pd.NA)

    # Drop rows with missing mandatory fields

    initial_rows = len(df)

    df = df.dropna(
        subset=["order_id", "drug_code"]
    )

    rejected_rows = initial_rows - len(df)

    logger.info(
        "Rows dropped due to missing mandatory data: %s",
        rejected_rows
    )

    # Convert numeric columns

    df["rebate_pct"] = pd.to_numeric(
        df["rebate_pct"],
        errors="coerce"
    ).fillna(0.00)

    df["vials_qty"] = pd.to_numeric(
        df["vials_qty"],
        errors="raise"
    ).astype("int64")

    df["unit_price"] = pd.to_numeric(
        df["unit_price"],
        errors="raise"
    ).astype(float)

    df["rebate_pct"] = df["rebate_pct"].astype(float)

    # Convert mixed date formats

    df["order_date"] = pd.to_datetime(
        df["order_date"],
        format="mixed",
        dayfirst=True
    ).dt.date

    # Remove duplicate order IDs

    initial_rows = len(df)

    df = df.drop_duplicates(
        subset=["order_id"],
        keep="last"
    )

    duplicate_rows = initial_rows - len(df)

    logger.info(
        "Duplicate rows removed: %s",
        duplicate_rows
    )

    # Calculate net amount

    df["net_amount"] = (
        df["vials_qty"]
        * df["unit_price"]
        * (1 - df["rebate_pct"] / 100.0)
    ).round(2)

    # Rename status column

    df = df.rename(
        columns={"status": "order_status"}
    )

    logger.info("STEP 6 and 7 completed successfully.")

    return df, rows_read


# ---------------------------------------------------------
# Part D: Idempotent Database Ingestion, Audit & Archiving
# ---------------------------------------------------------

# ---------------------------------------------------------
# 9. Load cleaned data into PostgreSQL
# ---------------------------------------------------------

def load_data(df, file_name, file_size, rows_read):

    logger.info(
        "STEP 8 and 9: Loading cleaned data and inserting audit records."
    )

    order_ids = df["order_id"].tolist()

    with engine.begin() as conn:

        # Delete existing records to prevent duplicates
        # when the script is executed again

        if order_ids:

            delete_query = text("""
                DELETE FROM pharma_clean_orders
                WHERE order_id IN :order_ids
            """).bindparams(
                bindparam("order_ids", expanding=True)
            )

            conn.execute(
                delete_query,
                {"order_ids": order_ids}
            )

        # Insert cleaned records

        df.to_sql(
            name="pharma_clean_orders",
            con=conn,
            if_exists="append",
            index=False
        )

        # Insert audit record

        conn.execute(text("""
            INSERT INTO csv_load_audit
            (file_name, file_size_kb, status,
             rows_read, rows_loaded, remarks)
            VALUES
            (:file_name, :file_size, 'SUCCESS',
             :rows_read, :rows_loaded, :remarks)
        """), {
            "file_name": file_name,
            "file_size": file_size,
            "rows_read": rows_read,
            "rows_loaded": len(df),
            "remarks": "Loaded successfully after cleansing and deduplication"
        })

    logger.info(
        "%s loaded successfully. Rows loaded: %s",
        file_name,
        len(df)
    )

    logger.info("STEP 8 and 9 completed successfully.")


# ---------------------------------------------------------
# 10. Process incoming CSV files
# ---------------------------------------------------------

def process_files():

    logger.info(
        "STEP 5: Scanning incoming directory for CSV files."
    )

    csv_files = sorted(
        incoming_dir.glob("*.csv")
    )

    for file_path in csv_files:

        logger.info(
            "Processing file: %s",
            file_path.name
        )

        # Validate file

        if not validate_file(file_path):
            continue

        file_size_kb = round(
            file_path.stat().st_size / 1024.0, 2
        )

        # Read CSV data

        df = pd.read_csv(file_path)

        # Clean data

        df, rows_read = clean_data(df)

        # Load data into database

        load_data(
            df,
            file_path.name,
            file_size_kb,
            rows_read
        )

        # Move successfully processed file to archive

        shutil.move(
            str(file_path),
            str(archive_dir / file_path.name)
        )

        logger.info(
            "%s moved to archive successfully.",
            file_path.name
        )

    logger.info(
        "STEP 10 completed: File processing and archiving finished."
    )


# ---------------------------------------------------------
# 11. Main function
# ---------------------------------------------------------

def main():

    start_time = datetime.now()

    logger.info(
        "CSV loader started at %s",
        start_time.strftime("%d/%m/%Y %H:%M:%S")
    )

    logger.info("STEP 1: Starting CSV loading process.")

    logger.info("STEP 2: Reading configuration file.")

    logger.info("STEP 2 completed successfully.")

    logger.info(
        "STEP 3: Creating directories and configuring logging."
    )

    logger.info("STEP 3 completed successfully.")

    # Initialize database tables

    initialize_schema()

    # Process incoming CSV files

    process_files()

    logger.info("STEP 11: Recording execution results.")

    logger.info("STEP 11 completed successfully.")

    end_time = datetime.now()

    logger.info(
        "CSV loader completed at %s",
        end_time.strftime("%d/%m/%Y %H:%M:%S")
    )


# ---------------------------------------------------------
# Execute main function
# ---------------------------------------------------------

if __name__ == "__main__":

    main()
