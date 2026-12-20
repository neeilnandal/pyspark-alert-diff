"""Compare two rule versions on the same accounts: what does the change do?"""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

KEY = ["bank", "account"]


def diff_flags(old: DataFrame, new: DataFrame) -> DataFrame:
    o = old.select(*KEY, "segment", "has_laundering_label",
                   F.col("flagged").alias("old_flagged"), F.col("flag_reason").alias("old_reason"))
    n = new.select(*KEY, F.col("flagged").alias("new_flagged"), F.col("flag_reason").alias("new_reason"))
    status = (
        F.when(F.col("old_flagged") & F.col("new_flagged"), "STILL_FLAGGED")
        .when(F.col("new_flagged"), "NEWLY_FLAGGED")
        .when(F.col("old_flagged"), "CLEARED")
        .otherwise("NOT_FLAGGED")
    )
    return o.join(n, KEY, "inner").withColumn("status", status)


def summarise(diffed: DataFrame) -> DataFrame:
    return (
        diffed.groupBy("segment", "status")
        .agg(F.count("*").alias("accounts"),
             F.sum("has_laundering_label").alias("with_laundering_label"))
        .orderBy("segment", "status")
    )
