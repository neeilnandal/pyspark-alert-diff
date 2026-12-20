"""Profile the full dataset before choosing rule thresholds."""
import sys
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from alert_diff.features import account_features
from alert_diff.intake import TS_FORMAT, read_raw, run_intake

START, END = "2022-09-01 00:00:00", "2022-09-10 23:59:59"  # documented period of HI-Small
t0 = time.time()
spark = (SparkSession.builder.master("local[*]").appName("profile")
         .config("spark.driver.memory", "4g")
         .config("spark.sql.shuffle.partitions", "16").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

raw = read_raw(spark, sys.argv[1]).cache()
accepted, rejected = run_intake(raw, START, END)
accepted, rejected = accepted.cache(), rejected.cache()
print("raw rows:", raw.count())
print("accepted rows:", accepted.count())
rejected.groupBy("reason_code").count().orderBy("reason_code").show(truncate=False)

ts = F.to_timestamp("timestamp", TS_FORMAT)
(raw.withColumn("day", F.to_date(ts)).groupBy("day")
 .agg(F.count("*").alias("rows"), F.sum(F.col("is_laundering").cast("int")).alias("laundering_labelled"))
 .orderBy("day").show(40, truncate=False))

feats = account_features(accepted).cache()
print("sending accounts:", feats.count())
for c in ["tx_count", "counterparties", "cross_currency_share"]:
    print(c, "p50 / p90 / p99 / p99.9:", feats.approxQuantile(c, [0.5, 0.9, 0.99, 0.999], 0.001))
print("accounts with tx_count >= 10:", feats.filter("tx_count >= 10").count())
print("share of accounts with a laundering label:", round(feats.agg(F.avg("has_laundering_label")).first()[0], 4))
feats.groupBy("segment").count().orderBy(F.desc("count")).show(truncate=False)
print(f"run time: {time.time() - t0:.0f} s")
