"""
Loader Module
Handles loading cleaned data into PostgreSQL and uploading to AWS S3.
"""

import pandas as pd
import psycopg2
from psycopg2.extras import execute_values
import boto3
import logging
import os
from io import StringIO

logger = logging.getLogger(__name__)


class Loader:
    def __init__(self, db_config: dict, s3_config: dict = None):
        self.db_config = db_config
        self.s3_config = s3_config or {}

    # ── PostgreSQL ────────────────────────────────────────────────────────────
    def _get_connection(self):
        return psycopg2.connect(
            host=self.db_config["host"],
            port=self.db_config.get("port", 5432),
            dbname=self.db_config["dbname"],
            user=self.db_config["user"],
            password=self.db_config["password"],
        )

    def load_to_postgres(self, df: pd.DataFrame, table: str = "hotel_bookings") -> int:
        logger.info(f"Loading {len(df)} records into PostgreSQL table '{table}'")

        df = df.copy()

        # Ensure correct types for postgres
        bool_cols = ["is_cancelled"]
        for col in bool_cols:
            if col in df.columns:
                df[col] = df[col].astype(bool)

        date_cols = ["checkin_date", "checkout_date", "created_date"]
        for col in date_cols:
            if col in df.columns:
                df[col] = pd.to_datetime(df[col], errors="coerce").dt.date
                df[col] = df[col].where(df[col].notna(), None)

        # Replace NaN with None for psycopg2
        df = df.drop(columns=["total_revenue"], errors="ignore")
        df = df.where(pd.notna(df), None)

        columns = list(df.columns)
        values = [tuple(row) for row in df.itertuples(index=False, name=None)]

        insert_sql = f"""
            INSERT INTO {table} ({', '.join(columns)})
            VALUES %s
            ON CONFLICT (booking_id) DO UPDATE SET
                hotel_name = EXCLUDED.hotel_name,
                category = EXCLUDED.category,
                country = EXCLUDED.country,
                price_per_night = EXCLUDED.price_per_night,
                rating = EXCLUDED.rating,
                nights_stayed = EXCLUDED.nights_stayed,
                payment_method = EXCLUDED.payment_method,
                checkin_date = EXCLUDED.checkin_date,
                checkout_date = EXCLUDED.checkout_date,
                created_date = EXCLUDED.created_date,
                is_cancelled = EXCLUDED.is_cancelled,
                guest_count = EXCLUDED.guest_count,
                updated_at = NOW();
        """

        conn = self._get_connection()
        try:
            with conn.cursor() as cur:
                execute_values(cur, insert_sql, values, page_size=500)
            conn.commit()
            logger.info(f"Successfully loaded {len(df)} records into '{table}'")
            return len(df)
        except Exception as e:
            conn.rollback()
            logger.error(f"Failed to load into PostgreSQL: {e}")
            raise
        finally:
            conn.close()

    def run_schema(self, schema_path: str):
        logger.info(f"Applying schema from {schema_path}")
        with open(schema_path, "r") as f:
            sql = f.read()
        conn = self._get_connection()
        try:
            with conn.cursor() as cur:
                cur.execute(sql)
            conn.commit()
            logger.info("Schema applied successfully")
        except Exception as e:
            conn.rollback()
            logger.error(f"Schema application failed: {e}")
            raise
        finally:
            conn.close()

    # ── AWS S3 ────────────────────────────────────────────────────────────────
    def _get_s3_client(self):
        return boto3.client(
            "s3",
            aws_access_key_id=os.getenv("AWS_ACCESS_KEY_ID"),
            aws_secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY"),
            region_name=os.getenv("AWS_REGION", "us-east-1"),
        )

    def upload_raw_to_s3(self, filepath: str) -> str:
        bucket = self.s3_config.get("bucket")
        key = self.s3_config.get("raw_key", "raw/hotel_bookings_raw.csv")
        if not bucket:
            logger.warning("S3 bucket not configured, skipping raw upload")
            return None
        logger.info(f"Uploading raw file to s3://{bucket}/{key}")
        try:
            s3 = self._get_s3_client()
            s3.upload_file(filepath, bucket, key)
            s3_uri = f"s3://{bucket}/{key}"
            logger.info(f"Raw file uploaded: {s3_uri}")
            return s3_uri
        except Exception as e:
            logger.error(f"S3 raw upload failed: {e}")
            raise

    def upload_clean_to_s3(self, df: pd.DataFrame) -> str:
        bucket = self.s3_config.get("bucket")
        key = self.s3_config.get("clean_key", "processed/hotel_bookings_clean.csv")
        if not bucket:
            logger.warning("S3 bucket not configured, skipping clean upload")
            return None
        logger.info(f"Uploading clean data to s3://{bucket}/{key}")
        try:
            csv_buffer = StringIO()
            df.to_csv(csv_buffer, index=False)
            s3 = self._get_s3_client()
            s3.put_object(
                Bucket=bucket,
                Key=key,
                Body=csv_buffer.getvalue().encode("utf-8"),
                ContentType="text/csv",
            )
            s3_uri = f"s3://{bucket}/{key}"
            logger.info(f"Clean data uploaded: {s3_uri}")
            return s3_uri
        except Exception as e:
            logger.error(f"S3 clean upload failed: {e}")
            raise
