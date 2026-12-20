"""A simple, readable risk rule whose thresholds live in a JSON config."""
import json

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def load_rule(path: str) -> dict:
    with open(path) as f:
        return json.load(f)


def apply_rule(features: DataFrame, rule: dict) -> DataFrame:
    enough = F.col("tx_count") >= rule["min_tx_count"]
    fan_out = enough & (F.col("counterparties") >= rule["min_counterparties"])
    cross = enough & (F.col("cross_currency_share") >= rule["min_cross_currency_share"])
    reason = (
        F.when(fan_out & cross, "FAN_OUT+CROSS_CURRENCY")
        .when(fan_out, "FAN_OUT")
        .when(cross, "CROSS_CURRENCY")
    )
    return features.select(
        "bank", "account", "segment", "has_laundering_label", reason.alias("flag_reason")
    ).withColumn("flagged", F.col("flag_reason").isNotNull())
