# SCD Type 2 — History Preservation

Second of three small ETL projects built to learn Slowly Changing Dimensions
by actually implementing them, not just reading about them. Same bank
transactions dataset as the other two, different strategy: **keep every
version** of a row instead of overwriting it.

When a transaction's data changes, the old row is closed out
(`end_date = NOW()`) and a new row is inserted (`start_date = NOW()`,
`end_date = NULL`). Nothing is ever deleted or overwritten — the table just
grows a new row per change. The current version of any transaction is
whichever row has `end_date IS NULL`.

This repo actually has two versions of the same idea, because the first one
turned out to have a real problem once I thought about it at scale.

## v1 — `etl_pipeline_rowbyrow.py`

The first thing I wrote. For every incoming row it runs a `SELECT` to check
if that transaction already exists, then either an `INSERT`, or an `UPDATE`
+ `INSERT` if the data changed. Straightforward to follow, one Python loop
iteration per row.

The problem: that's one or more database round trips *per row*. Fine for a
handful of test rows, but a batch of a few thousand transactions means a few
thousand separate queries — the database becomes the bottleneck long before
the actual logic does.

Pulls CSVs from S3 (`raw/` prefix), writes to `bank_transactions`.

```bash
python etl_pipeline_rowbyrow.py
```

## v2 — `etl_pipeline_staging.py`

Once I noticed the round-trip problem, I rewrote it to work in batches
instead of row by row:

1. Load the whole incoming file into a **staging table**
   (`bank_transactions_scd2_staging`) in one bulk insert, not one insert per row
2. Compute an MD5 hash per row up front — comparing "did this change" then
   becomes one hash comparison instead of checking 15 columns individually
3. Run two SQL statements against the *entire batch at once*:
   - expire every active row whose hash no longer matches
   - insert a new version for every row that's new or changed
4. No more querying the database per row — the number of queries stays
   constant no matter how big the batch is

This writes to its own table, `bank_transactions_scd2`, so it can be run
against the same database as v1 without the two clashing. Reads from a
local CSV rather than S3.

```bash
python etl_pipeline_staging.py
```

## Table (same shape, different name per version)

```sql
CREATE TABLE bank_transactions(   -- bank_transactions_scd2 in v2
    row_id SERIAL PRIMARY KEY,
    transaction_id VARCHAR(50),
    account_id VARCHAR(50),
    transaction_amount DECIMAL(15,2),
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
    account_balance DECIMAL(15,2),
    previous_transaction_date TIMESTAMP,
    start_date TIMESTAMP DEFAULT NOW(),
    end_date TIMESTAMP DEFAULT NULL
    -- v2 also has a row_hash column, used for change detection
);
```

Same `transaction_id` shows up multiple times in this table — once per
version. Always filter `WHERE end_date IS NULL` if you just want the
current state.

## Setup

```bash
pip install -r requirements.txt
cp .env.example .env
```

v1 needs an S3 bucket with CSVs under `raw/`. v2 just needs
`bank_transactions_data_2.csv` sitting in the project folder.

## The other two

- [`scd1-etl-pipeline`](../scd1-etl-pipeline) — same dataset, overwrite
  instead of versioning
- [`scd-merge-etl-pipeline`](../scd-merge-etl-pipeline) — takes the "batch
  it, don't loop it" idea from v2 further, doing the whole update/insert
  logic as a single SQL `MERGE` statement
