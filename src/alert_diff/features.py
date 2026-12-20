"""Account-level features: one row per sending account."""
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

KEY = ["bank", "account"]


def account_features(accepted: DataFrame) -> DataFrame:
    sent = accepted.select(
        F.col("from_bank").alias("bank"),
        F.col("from_account").alias("account"),
        "to_bank", "to_account", "payment_format", "is_laundering",
        (F.col("payment_currency") != F.col("receiving_currency")).cast("int").alias("cross_currency"),
    )
    base = sent.groupBy(*KEY).agg(
        F.count("*").alias("tx_count"),
        F.countDistinct("to_bank", "to_account").alias("counterparties"),
        F.avg("cross_currency").alias("cross_currency_share"),
        F.max("is_laundering").alias("has_laundering_label"),
    )
    most_used = Window.partitionBy(*KEY).orderBy(F.desc("count"), F.asc("payment_format"))
    segment = (
        sent.groupBy(*KEY, "payment_format").count()
        .withColumn("rank", F.row_number().over(most_used))
        .filter("rank = 1")
        .select(*KEY, F.col("payment_format").alias("segment"))
    )
    return base.join(segment, KEY)
