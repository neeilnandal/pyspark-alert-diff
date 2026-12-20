from alert_diff.diff import diff_flags, summarise
from alert_diff.features import account_features
from alert_diff.intake import RAW_SCHEMA, run_intake
from alert_diff.rules import apply_rule

START, END = "2022-09-01 00:00:00", "2022-09-10 23:59:59"


def tx(src, dst, minute, rec_cur="US Dollar", fmt="ACH", label="0"):
    return [f"2022/09/01 00:{minute:02d}", "1", src, "2", dst, "100", rec_cur,
            "100", "US Dollar", fmt, label]


def accepted(spark, rows):
    acc, rej = run_intake(spark.createDataFrame(rows, RAW_SCHEMA), START, END)
    assert rej.count() == 0
    return acc


def test_account_features(spark):
    rows = [tx("A", "X", 1), tx("A", "Y", 2, rec_cur="Euro"),
            tx("A", "Y", 3, fmt="Cheque", label="1"), tx("B", "X", 4)]
    f = {r.account: r for r in account_features(accepted(spark, rows)).collect()}
    assert f["A"].tx_count == 3 and f["A"].counterparties == 2
    assert abs(f["A"].cross_currency_share - 1 / 3) < 1e-9
    assert f["A"].segment == "ACH" and f["A"].has_laundering_label == 1
    assert f["B"].tx_count == 1 and f["B"].has_laundering_label == 0


def test_rule_flags_with_reason(spark):
    rule = {"min_tx_count": 2, "min_counterparties": 2, "min_cross_currency_share": 0.5}
    rows = [tx("A", "X", 1), tx("A", "Y", 2),
            tx("C", "X", 3, rec_cur="Euro"), tx("C", "X", 4, rec_cur="Euro"),
            tx("D", "X", 5)]
    flags = {r.account: r for r in apply_rule(account_features(accepted(spark, rows)), rule).collect()}
    assert flags["A"].flag_reason == "FAN_OUT"
    assert flags["C"].flag_reason == "CROSS_CURRENCY"
    assert flags["D"].flagged is False


def test_diff_classifies_every_account(spark):
    rows = [tx("A", "X", 1), tx("A", "Y", 2),
            tx("C", "X", 3, rec_cur="Euro"), tx("C", "Y", 4),
            tx("D", "X", 5), tx("D", "X", 6),
            tx("E", "X", 7, rec_cur="Euro"), tx("E", "X", 8, rec_cur="Euro")]
    feats = account_features(accepted(spark, rows))
    old = apply_rule(feats, {"min_tx_count": 2, "min_counterparties": 2, "min_cross_currency_share": 1.1})
    new = apply_rule(feats, {"min_tx_count": 2, "min_counterparties": 3, "min_cross_currency_share": 0.5})
    diffed = diff_flags(old, new)
    status = {r.account: r.status for r in diffed.collect()}
    assert status == {"A": "CLEARED", "C": "STILL_FLAGGED", "D": "NOT_FLAGGED", "E": "NEWLY_FLAGGED"}
    assert sum(r.accounts for r in summarise(diffed).collect()) == 4
