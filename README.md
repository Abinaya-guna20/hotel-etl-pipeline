# 🏨 Hotel Bookings ETL Pipeline

A production-grade ETL (Extract, Transform, Load) pipeline for hotel booking data, built with Python, PostgreSQL, and AWS S3.

---

## 📁 Project Structure

```
hotel_etl_pipeline/
│
├── data/
│   ├── generate_dataset.py         # Generates 12,000+ raw records with dirty data
│   ├── raw_hotel_bookings.csv      # Raw dataset (generated, not committed to git)
│   └── cleaned_hotel_bookings.csv  # Output of the ETL process
│
├── etl/
│   ├── extractor.py                # Extracts from local CSV or AWS S3
│   ├── transformer.py              # Cleans, standardizes, validates data
│   └── loader.py                   # Loads into PostgreSQL + uploads to S3
│
├── sql/
│   ├── schema.sql                  # Table definitions, indexes, views, constraints
│   └── analytical_queries.sql      # 6 analytical queries with EXPLAIN ANALYZE
│
├── logs/
│   ├── pipeline_YYYYMMDD_HHMMSS.log  # Timestamped run logs
│   └── rejected_records.csv          # Records that failed validation
│
├── run_pipeline.py                 # ← MAIN ENTRY POINT
├── requirements.txt
├── .env.example
├── .gitignore
└── README.md
```

---

## 🚀 Quick Start

### 1. Clone and install

```bash
git clone https://github.com/yourusername/hotel-etl-pipeline.git
cd hotel-etl-pipeline
pip install -r requirements.txt
```

### 2. Configure environment

```bash
cp .env.example .env
# Edit .env with your PostgreSQL credentials and AWS keys
```

### 3. Set up PostgreSQL

```bash
psql -U postgres -c "CREATE DATABASE hotel_etl;"
```

### 4. Generate dataset & run the full pipeline

```bash
python run_pipeline.py --generate --skip-s3
```

### 5. Run with S3 integration

```bash
python run_pipeline.py --generate
```

### Available flags

| Flag | Description |
|------|-------------|
| `--generate` | Regenerate the raw dataset before running |
| `--source s3` | Extract raw data from S3 instead of local CSV |
| `--skip-s3` | Skip all S3 upload steps |

---

## 📊 Dataset

The dataset simulates real-world hotel booking data with **12,000+ records** and intentional data quality issues.

### Columns

| Column | Type | Description |
|--------|------|-------------|
| `booking_id` | VARCHAR | Primary key (HTL-XXXXX) |
| `hotel_name` | VARCHAR | Hotel brand name |
| `category` | VARCHAR | Luxury / Business / Budget / Resort / Boutique |
| `country` | VARCHAR | Guest's country |
| `price_per_night` | NUMERIC | Nightly rate in USD |
| `rating` | NUMERIC | Guest rating (1.0–5.0) |
| `nights_stayed` | INTEGER | Duration of stay |
| `total_revenue` | NUMERIC | Computed: price × nights |
| `payment_method` | VARCHAR | Credit Card / Cash / PayPal / etc. |
| `checkin_date` | DATE | Check-in date |
| `checkout_date` | DATE | Check-out date |
| `created_date` | DATE | Booking creation date |
| `is_cancelled` | BOOLEAN | Whether booking was cancelled |
| `guest_count` | INTEGER | Number of guests |

### Intentional dirty data (for ETL demonstration)

- **Mixed date formats**: `2023-01-15`, `15/01/2023`, `01-15-2023`, `15-Jan-2023`
- **Inconsistent casing**: `LUXURY`, `luxury`, `Luxury`
- **Country aliases**: `US`, `usa`, `United States`
- **Missing values**: ~3–5% across numeric and string columns
- **Invalid values**: Negative prices, ratings > 5.0, checkout before checkin
- **Duplicate rows**: ~3% deliberate duplicates

---

## ⚙️ ETL Pipeline Steps

### Step 1: Extract
- Reads raw CSV from local path or AWS S3
- Uploads raw file to S3 (`raw/` prefix) for archival

### Step 2: Transform
All transformations are logged. Each step:

| Step | Action |
|------|--------|
| Column standardization | Strip whitespace, lowercase column names |
| Hotel name cleaning | Strip, Title-case, nullify blanks |
| Category normalization | Map all casing variants → canonical form |
| Country normalization | Map aliases (US, USA, uk) → full name |
| Price cleaning | Coerce to numeric, replace negatives with null, fill median per category |
| Rating cleaning | Out-of-range values → null, fill median |
| Nights cleaning | Coerce to int, clip at minimum 1, fill median |
| Revenue recalculation | Recompute as `price × nights` |
| Payment normalization | Map all variants → canonical form |
| Date parsing | Try 8 formats, standardize to `YYYY-MM-DD`, swap inverted dates |
| Boolean cleaning | Map Yes/No/1/0/True/False → boolean |
| Duplicate removal | Deduplicate on `booking_id`, then on semantic columns |
| Constraint validation | Reject records failing business rules |

### Step 3: Load
- Applies `schema.sql` to PostgreSQL (idempotent)
- Inserts clean records using batch `execute_values` (500 rows/batch)
- Uses `ON CONFLICT DO UPDATE` (upsert) for idempotent re-runs
- Uploads clean CSV to S3 (`processed/` prefix)

---

## 🗄️ Database Design

### Schema highlights

```sql
CREATE TABLE hotel_bookings (
    booking_id      VARCHAR(20)   PRIMARY KEY,
    hotel_name      VARCHAR(100)  NOT NULL,
    category        VARCHAR(20)   NOT NULL CHECK (category IN ('Luxury','Business','Budget','Resort','Boutique')),
    price_per_night NUMERIC(10,2) NOT NULL CHECK (price_per_night > 0),
    rating          NUMERIC(3,1)  NOT NULL CHECK (rating BETWEEN 1.0 AND 5.0),
    total_revenue   NUMERIC(12,2) GENERATED ALWAYS AS (price_per_night * nights_stayed) STORED,
    ...
    CONSTRAINT valid_dates CHECK (checkout_date IS NULL OR checkout_date >= checkin_date)
);
```

### Indexes (7 total)

| Index | Type | Purpose |
|-------|------|---------|
| `idx_bookings_category` | B-tree | Revenue queries grouped by category |
| `idx_bookings_checkin_date` | B-tree | Monthly growth date range scans |
| `idx_bookings_created_date` | B-tree | Booking creation timeline |
| `idx_bookings_country` | B-tree | Average rating by country |
| `idx_bookings_country_category` | Composite B-tree | Combined filter queries |
| `idx_bookings_active` | Partial B-tree | Active bookings only (WHERE is_cancelled = FALSE) |
| `idx_bookings_revenue` | B-tree DESC | Revenue leaderboards |

---

## 📈 Analytical Queries

### Query 1: Top categories by revenue

```sql
SELECT category, COUNT(*), ROUND(SUM(total_revenue), 2) AS total_revenue,
       ROUND(100.0 * SUM(total_revenue) / SUM(SUM(total_revenue)) OVER (), 2) AS share_pct
FROM hotel_bookings WHERE is_cancelled = FALSE
GROUP BY category ORDER BY total_revenue DESC;
```

**Optimization**: Uses partial index `idx_bookings_active` (only active rows) — avoids scanning cancelled records entirely.

---

### Query 2: Monthly booking growth

```sql
WITH monthly AS (
    SELECT DATE_TRUNC('month', checkin_date) AS month, COUNT(*), SUM(total_revenue)
    FROM hotel_bookings WHERE is_cancelled = FALSE GROUP BY 1
),
growth AS (
    SELECT *, LAG(total_revenue) OVER (ORDER BY month) AS prev_revenue FROM monthly
)
SELECT month, total_revenue,
       ROUND(100.0 * (total_revenue - prev_revenue) / NULLIF(prev_revenue, 0), 2) AS growth_pct
FROM growth ORDER BY month;
```

**Optimization**: `idx_bookings_checkin_date` enables index scan for date range filtering — avoids full table scan.

---

### Query 3: Average rating by country

```sql
SELECT country, COUNT(*), ROUND(AVG(rating), 2) AS avg_rating,
       ROUND(SUM(total_revenue), 2) AS total_revenue
FROM hotel_bookings WHERE country IS NOT NULL
GROUP BY country HAVING COUNT(*) >= 5 ORDER BY avg_rating DESC;
```

**Optimization**: `idx_bookings_country` enables index-scan GROUP BY — much faster than sequential scan + sort.

---

## ☁️ AWS Integration

### Architecture
```
Local CSV ──→ S3 (raw/)          # Archive raw data
    ↓
ETL Pipeline
    ↓
S3 (processed/)                   # Store clean output
    ↓
PostgreSQL                        # Analytical database
```

### IAM Policy (least privilege)

```json
{
    "Version": "2012-10-17",
    "Statement": [
        {
            "Effect": "Allow",
            "Action": ["s3:PutObject", "s3:GetObject", "s3:ListBucket"],
            "Resource": [
                "arn:aws:s3:::your-hotel-etl-bucket",
                "arn:aws:s3:::your-hotel-etl-bucket/*"
            ]
        }
    ]
}
```

- No hardcoded credentials — all via environment variables
- IAM user has S3 access to the specific bucket only
- No admin permissions, no EC2/RDS permissions

---

## 📐 Scalability & Architecture Thinking

### Scaling to 1 million+ records

**Chunked processing**
Instead of loading all records into memory, use pandas chunking:
```python
for chunk in pd.read_csv(filepath, chunksize=50_000):
    df_clean = transformer.transform(chunk)
    loader.load_to_postgres(df_clean)
```
This keeps memory usage constant regardless of dataset size.

**Parallel processing**
Split the dataset by partition (e.g., by country or date range) and use Python's `multiprocessing` or Apache Spark for distributed transformation.

**Database partitioning**
For 1M+ rows, partition the table by `checkin_date` using PostgreSQL range partitioning:
```sql
CREATE TABLE hotel_bookings (...)
PARTITION BY RANGE (checkin_date);

CREATE TABLE hotel_bookings_2023 PARTITION OF hotel_bookings
FOR VALUES FROM ('2023-01-01') TO ('2024-01-01');
```
This allows queries filtered by date to touch only relevant partitions.

---

### Scheduling

**Cron (simple)**
```bash
# Run pipeline daily at 2am
0 2 * * * cd /app && python run_pipeline.py >> logs/cron.log 2>&1
```

**Apache Airflow (production)**
```python
with DAG('hotel_etl', schedule_interval='@daily') as dag:
    generate = PythonOperator(task_id='generate', python_callable=generate_dataset)
    extract  = PythonOperator(task_id='extract',  python_callable=run_extract)
    transform= PythonOperator(task_id='transform',python_callable=run_transform)
    load     = PythonOperator(task_id='load',     python_callable=run_load)
    generate >> extract >> transform >> load
```

---

### Index strategy evolution

| Scale | Strategy |
|-------|----------|
| 10K rows | Standard B-tree indexes (current) |
| 100K rows | Add BRIN indexes on date columns (very compact, great for time-series) |
| 1M+ rows | Partitioning by date + partition-local indexes; consider covering indexes |
| 10M+ rows | Move to columnar storage (Redshift, BigQuery, or pg_partman + pg_cron) |

---

### Failure handling

| Failure scenario | Handling |
|-----------------|----------|
| Bad record | Written to `logs/rejected_records.csv` with reason; pipeline continues |
| DB connection failure | Raised exception with rollback; logged; pipeline exits with error code |
| S3 upload failure | Logged as WARNING; pipeline continues (S3 is non-critical) |
| Mid-load crash | `ON CONFLICT DO UPDATE` ensures re-run is safe (idempotent upsert) |
| Schema mismatch | Schema is applied fresh at start of each run |

For production, add alerting (SNS/Slack) and a dead-letter queue for rejected records.

---

## 🔧 Development

```bash
# Run only the transform step for testing
python -c "
from etl.extractor import Extractor
from etl.transformer import Transformer
df = Extractor({'source':'local'}).extract('data/raw_hotel_bookings.csv')
clean = Transformer('logs/rejected_records.csv').transform(df)
print(clean.describe())
"

# View rejected records
cat logs/rejected_records.csv

# Connect to PostgreSQL and run queries
psql -U postgres -d hotel_etl -f sql/analytical_queries.sql
```

---

## 📋 Results Summary

| Metric | Value |
|--------|-------|
| Raw records | 12,360 |
| Clean records loaded | ~11,737 |
| Rejected records | ~623 |
| Rejection rate | ~5% |
| Duplicates removed | ~360 |
| Pipeline runtime | < 10 seconds |
| PostgreSQL table size | ~3 MB |
| S3 files | 2 (raw + processed) |

---

## 👤 Author

Built as part of the Associate Data Engineer technical assessment.
