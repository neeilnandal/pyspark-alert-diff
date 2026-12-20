"""Intake: read raw transactions as text, type them, and reject bad rows with a reason code."""
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

RAW_COLUMNS = [
    "timestamp", "from_bank", "from_account", "to_bank", "to_account",
    "amount_received", "receiving_currency", "amount_paid", "payment_currency",
    "payment_format", "is_laundering",
]
RAW_SCHEMA = StructType([StructField(c, StringType(), True) for c in RAW_COLUMNS])
TS_FORMAT = "yyyy/MM/dd HH:mm"


def read_raw(spark: SparkSession, path: str) -> DataFrame:
    """Read the CSV with our own column names; every value starts as text."""
    return spark.read.csv(path, header=True, schema=RAW_SCHEMA)


def run_intake(raw: DataFrame, window_start: str, window_end: str):
    """Return (accepted, rejected). Each rejected row carries exactly one reason code."""
    paid = F.col("amount_paid").cast("double")
    received = F.col("amount_received").cast("double")

    missing = None
    for c in RAW_COLUMNS:
        empty = F.col(c).isNull() | (F.trim(F.col(c)) == "")
        missing = empty if missing is None else (missing | empty)

    same_row = Window.partitionBy(*RAW_COLUMNS).orderBy("_row_id")
    df = (
        raw.withColumn("_row_id", F.monotonically_increasing_id())
        .withColumn("_copy_number", F.row_number().over(same_row))
        .withColumn("ts", F.to_timestamp("timestamp", TS_FORMAT))
    )

    start = F.lit(window_start).cast("timestamp")
    end = F.lit(window_end).cast("timestamp")
    reason = (
        F.when(missing, "R01_MISSING_FIELD")
        .when(F.col("ts").isNull(), "R02_BAD_TIMESTAMP")
        .when(paid.isNull() | received.isNull() | (paid < 0) | (received < 0), "R03_BAD_AMOUNT")
        .when((F.col("ts") < start) | (F.col("ts") > end), "R04_OUT_OF_WINDOW")
        .when(F.col("_copy_number") > 1, "R05_DUPLICATE")
    )
    df = df.withColumn("reason_code", reason)

    rejected = df.filter(F.col("reason_code").isNotNull()).select(*RAW_COLUMNS, "reason_code")
    accepted = df.filter(F.col("reason_code").isNull()).select(
        "ts", "from_bank", "from_account", "to_bank", "to_account",
        received.alias("amount_received"), "receiving_currency",
        paid.alias("amount_paid"), "payment_currency", "payment_format",
        F.col("is_laundering").cast("int").alias("is_laundering"),
    )
    return accepted, rejected
