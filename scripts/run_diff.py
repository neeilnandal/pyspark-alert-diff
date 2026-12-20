"""Full run: intake, account features, two rule versions, diff, and a one-page Markdown report."""
import os
import sys
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from alert_diff.diff import diff_flags, summarise
from alert_diff.features import account_features
from alert_diff.intake import read_raw, run_intake
from alert_diff.rules import apply_rule, load_rule

START, END = "2022-09-01 00:00:00", "2022-09-10 23:59:59"  # documented period of HI-Small
STATUSES = ["NEWLY_FLAGGED", "CLEARED", "STILL_FLAGGED", "NOT_FLAGGED"]

data_path, old_path, new_path = sys.argv[1], sys.argv[2], sys.argv[3]
t0 = time.time()
spark = (SparkSession.builder.master("local[*]").appName("alert-diff")
         .config("spark.driver.memory", "4g")
         .config("spark.sql.shuffle.partitions", "16").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

raw = read_raw(spark, data_path).cache()
accepted, rejected = run_intake(raw, START, END)
accepted = accepted.cache()
raw_rows, accepted_rows = raw.count(), accepted.count()
rejected_by_reason = {r["reason_code"]: r["count"] for r in rejected.groupBy("reason_code").count().collect()}

old_rule, new_rule = load_rule(old_path), load_rule(new_path)
features = account_features(accepted).cache()
diffed = diff_flags(apply_rule(features, old_rule), apply_rule(features, new_rule)).cache()

totals = {r["status"]: (r["accounts"], r["labelled"]) for r in diffed.groupBy("status")
          .agg(F.count("*").alias("accounts"), F.sum("has_laundering_label").alias("labelled")).collect()}
by_segment = summarise(diffed).filter("status IN ('NEWLY_FLAGGED', 'CLEARED')").collect()
changes = [f"{k}: {old_rule[k]} -> {new_rule[k]}" for k in old_rule if k != "name" and old_rule[k] != new_rule.get(k)]

lines = [
    f"# Alert Diff report: {old_rule['name']} -> {new_rule['name']}",
    "",
    "Synthetic data (IBM Transactions for Anti Money Laundering, HI-Small). The counts show the method, "
    "not real alert rates. The release decision stays with the model owner.",
    "",
    "## Intake",
    f"- Rows read: {raw_rows:,}; accepted: {accepted_rows:,}; rejected: {raw_rows - accepted_rows:,}",
] + [f"- {code}: {n:,}" for code, n in sorted(rejected_by_reason.items())] + [
    "",
    "## Rule change",
] + [f"- {c}" for c in changes] + [
    "",
    f"## Effect on {sum(v[0] for v in totals.values()):,} accounts",
    "| Status | Accounts | With synthetic laundering label | Label rate |",
    "|---|---|---|---|",
] + [f"| {s} | {totals.get(s, (0, 0))[0]:,} | {totals.get(s, (0, 0))[1]:,} | "
     f"{(totals.get(s, (0, 0))[1] / totals[s][0] * 100 if totals.get(s, (0, 0))[0] else 0):.2f}% |" for s in STATUSES] + [
    "",
    "## Changed accounts by segment (most-used payment format)",
    "| Segment | Status | Accounts | With synthetic laundering label |",
    "|---|---|---|---|",
] + [f"| {r['segment']} | {r['status']} | {r['accounts']:,} | {r['with_laundering_label']:,} |" for r in by_segment] + [
    "",
    f"Run time: {time.time() - t0:.0f} s on a 2-core, 8 GB machine (Spark local mode).",
]
os.makedirs("reports", exist_ok=True)
with open("reports/diff_report.md", "w") as f:
    f.write("\n".join(lines) + "\n")
print("\n".join(lines))
