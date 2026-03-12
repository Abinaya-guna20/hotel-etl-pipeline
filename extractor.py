"""
Extractor Module
Handles loading raw data from local CSV or S3.
"""

import pandas as pd
import boto3
import logging
import os
from io import StringIO

logger = logging.getLogger(__name__)


class Extractor:
    def __init__(self, config: dict):
        self.config = config
        self.source = config.get("source", "local")

    def extract_from_local(self, filepath: str) -> pd.DataFrame:
        logger.info(f"Extracting data from local file: {filepath}")
        df = pd.read_csv(filepath, dtype=str, keep_default_na=False, na_values=["", "NULL", "null", "N/A", "n/a"])
        logger.info(f"Extracted {len(df)} raw records with {len(df.columns)} columns")
        return df

    def extract_from_s3(self, bucket: str, key: str) -> pd.DataFrame:
        logger.info(f"Extracting data from S3: s3://{bucket}/{key}")
        try:
            s3_client = boto3.client(
                "s3",
                aws_access_key_id=os.getenv("AWS_ACCESS_KEY_ID"),
                aws_secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY"),
                region_name=os.getenv("AWS_REGION", "us-east-1"),
            )
            response = s3_client.get_object(Bucket=bucket, Key=key)
            content = response["Body"].read().decode("utf-8")
            df = pd.read_csv(
                StringIO(content),
                dtype=str,
                keep_default_na=False,
                na_values=["", "NULL", "null", "N/A", "n/a"]
            )
            logger.info(f"Extracted {len(df)} records from S3")
            return df
        except Exception as e:
            logger.error(f"Failed to extract from S3: {e}")
            raise

    def extract(self, filepath: str = None) -> pd.DataFrame:
        if self.source == "s3":
            bucket = self.config["s3_bucket"]
            key = self.config["s3_raw_key"]
            return self.extract_from_s3(bucket, key)
        else:
            return self.extract_from_local(filepath)
