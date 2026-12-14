"""Explicit schemas for the landing files. We never use inferSchema: a schema change
upstream has to be a deliberate new branch here, not a silent type change.
Field order matches the CSV header order (Spark checks headers positionally)."""
from pyspark.sql.types import (DateType, DoubleType, LongType, StringType, StructField, StructType,
                               TimestampType)

_KEY = [
    StructField("date", DateType()),
    StructField("hour", LongType()),
    StructField("account_id", StringType()),
    StructField("campaign_id", StringType()),
    StructField("ad_group_id", StringType()),
    StructField("keyword_id", StringType()),
    StructField("device", StringType()),
    StructField("impressions", LongType()),
    StructField("clicks", LongType()),
]

# v1: cost as a decimal in account currency
V1_SCHEMA = StructType(_KEY + [
    StructField("cost", StringType()),          # parsed to decimal explicitly, never via float
    StructField("currency", StringType()),
    StructField("conversions", DoubleType()),
    StructField("ingested_at", TimestampType()),
])

# v2: Google Ads API style, cost in micros and customer_currency_code
V2_SCHEMA = StructType(_KEY + [
    StructField("cost_micros", LongType()),
    StructField("customer_currency_code", StringType()),
    StructField("conversions", DoubleType()),
    StructField("ingested_at", TimestampType()),
])

FX_SCHEMA = StructType([
    StructField("date", DateType()),
    StructField("currency", StringType()),
    StructField("usd_rate", DoubleType()),
])

# column order of raw.ads_cost in BigQuery (see loaders/ddl.sql)
OUTPUT_COLUMNS = ["cost_date", "hour", "account_id", "campaign_id", "ad_group_id", "keyword_id", "device",
                  "impressions", "clicks", "conversions", "cost_amount", "currency_code", "usd_rate",
                  "cost_usd", "ingested_at"]

NATURAL_KEY = ["date", "hour", "account_id", "campaign_id", "ad_group_id", "keyword_id", "device"]
