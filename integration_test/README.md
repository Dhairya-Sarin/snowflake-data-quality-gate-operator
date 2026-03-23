# Integration Test — Real S3 + Snowflake + Airflow

This folder contains everything you need to test the operator against actual cloud infrastructure.

## Prerequisites

| What | Free tier? | Sign-up |
|---|---|---|
| **AWS account** with an S3 bucket | Yes (5GB free) | https://aws.amazon.com/free |
| **Snowflake account** | Yes (30-day trial, $400 credits) | https://signup.snowflake.com |
| **Docker Desktop** | Yes | https://docker.com/products/docker-desktop |

## Step-by-step

### Step 1 — Create a Snowflake trial account

Go to https://signup.snowflake.com and sign up. Note down:
- **Account identifier** (e.g. `abc12345.us-east-1`)
- **Username** and **password**
- **Warehouse name** (default: `COMPUTE_WH`)
- Create a database: `CREATE DATABASE TEST_DB;`

### Step 2 — Set up S3 access from Snowflake

**Option A: Storage integration (recommended)**

In the Snowflake console, run:
```sql
CREATE OR REPLACE STORAGE INTEGRATION s3_integration
  TYPE = EXTERNAL_STAGE
  STORAGE_PROVIDER = 'S3'
  ENABLED = TRUE
  STORAGE_AWS_ROLE_ARN = 'arn:aws:iam::YOUR_ACCOUNT_ID:role/snowflake-s3-role'
  STORAGE_ALLOWED_LOCATIONS = ('s3://YOUR_BUCKET/');

-- Get the ARN and external ID to configure the IAM trust policy
DESC INTEGRATION s3_integration;
```

Then create an IAM role in AWS that trusts the Snowflake account. See:
https://docs.snowflake.com/en/user-guide/data-load-s3-config-storage-integration

**Option B: Direct credentials (simpler for testing)**

Set `STORAGE_INTEGRATION = None` in the DAG and use `AWS_KEY_ID` / `AWS_SECRET_KEY`
in the Airflow AWS connection. Less secure but faster to set up.

### Step 3 — Seed test data into S3

```bash
cd airflow-provider-s3-snowflake-quality

pip install boto3 pyarrow

python integration_test/01_seed_s3.py \
    --bucket YOUR_BUCKET \
    --profile YOUR_AWS_PROFILE
```

This uploads two parquet files:
- `s3://BUCKET/test-quality-operator/good_data/orders.parquet` — 50 clean rows
- `s3://BUCKET/test-quality-operator/bad_data/orders.parquet` — 5 rows with nulls, dupes, invalid values

### Step 4 — Create Snowflake tables

```bash
pip install snowflake-connector-python

python integration_test/02_setup_snowflake.py \
    --account   YOUR_ACCOUNT \
    --user      YOUR_USER \
    --password  YOUR_PASSWORD \
    --database  TEST_DB \
    --warehouse COMPUTE_WH
```

### Step 5 — Start local Airflow

```bash
cd integration_test
docker compose up -d
```

Wait ~60 seconds, then open http://localhost:8080 (login: `admin` / `admin`).

### Step 6 — Configure Airflow connections

In the Airflow UI → Admin → Connections, create:

**Snowflake connection** (`snowflake_test`):
| Field | Value |
|---|---|
| Connection ID | `snowflake_test` |
| Connection Type | Snowflake |
| Account | `abc12345.us-east-1` |
| Login | your username |
| Password | your password |
| Schema | `PUBLIC` |
| Extra | `{"database": "TEST_DB", "warehouse": "COMPUTE_WH", "role": "SYSADMIN"}` |

**AWS connection** (`aws_test`):
| Field | Value |
|---|---|
| Connection ID | `aws_test` |
| Connection Type | Amazon Web Services |
| AWS Access Key ID | your key |
| AWS Secret Access Key | your secret |
| Extra | `{"region_name": "us-east-1"}` |

### Step 7 — Update the DAG config

Edit `integration_test/dags/test_dag.py` and update the variables at the top:
```python
S3_BUCKET            = "your-actual-bucket"
TARGET_DATABASE      = "TEST_DB"
STORAGE_INTEGRATION  = "s3_integration"  # or None
```

### Step 8 — Trigger the DAG

In the Airflow UI:
1. Find `integration_test_s3_snowflake_quality`
2. Toggle the DAG ON
3. Click the play button → "Trigger DAG"

### Step 9 — Read the results

**Expected outcome in the Airflow UI:**

| Task | Expected State | What it proves |
|---|---|---|
| `reset_orders_table` | ✅ success | cleanup ran |
| `test_1_good_data_append` | ✅ success | 50 rows staged, 7 checks passed, promoted |
| `verify_1_rows_promoted` | ✅ success | 50 rows actually in ORDERS table |
| `test_2_good_data_merge` | ✅ success | same 50 rows merged, no duplicates |
| `verify_2_no_duplicates` | ✅ success | still 50 rows (not 100) |
| `reset_bad_test_table` | ✅ success | cleanup ran |
| `test_3_bad_data_fail` | ❌ **failed** | checks caught problems, raised RuntimeError |
| `test_4_bad_data_quarantine` | ❌ **failed** | checks caught problems, files quarantined |

**Tests 3 and 4 are SUPPOSED to fail** — that's the whole point. Click on them and check the logs. You should see:

```
❌ NullCheck: Null check failed on 'ORDER_ID': 20.00% nulls (max 0.00%)
❌ UniquenessCheck: Uniqueness check failed on (ORDER_ID): found 1+ duplicate groups
❌ AcceptedValuesCheck: found unexpected values ['INVALID', 'unknown']
❌ CustomSQLCheck: query returned 1 row(s)
```

### Step 10 — Verify with the script

```bash
python integration_test/03_verify_results.py \
    --account   YOUR_ACCOUNT \
    --user      YOUR_USER \
    --password  YOUR_PASSWORD \
    --database  TEST_DB \
    --warehouse COMPUTE_WH \
    --bucket    YOUR_BUCKET \
    --profile   YOUR_AWS_PROFILE
```

Expected output:
```
  ✅ CHECK 1: ORDERS has 50 rows (expected 50)
  ✅ CHECK 2: ORDERS_BAD_TEST has 0 rows (expected 0)
  ✅ CHECK 3: No leftover staging tables found
  ✅ CHECK 4: Found file(s) in quarantine prefix
```

### Step 11 — Clean up

```bash
# Stop Airflow
cd integration_test && docker compose down -v

# Remove cloud resources
python integration_test/04_cleanup.py \
    --account   YOUR_ACCOUNT \
    --user      YOUR_USER \
    --password  YOUR_PASSWORD \
    --database  TEST_DB \
    --warehouse COMPUTE_WH \
    --bucket    YOUR_BUCKET \
    --profile   YOUR_AWS_PROFILE
```

## Cost estimate

- **Snowflake**: ~$0.10 of credits (1 minute of warehouse time)
- **S3**: ~$0.001 (two tiny parquet files)
- **Total**: under $0.15 for the full test
