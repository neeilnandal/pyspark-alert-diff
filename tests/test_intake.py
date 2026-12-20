from alert_diff.intake import RAW_COLUMNS, RAW_SCHEMA, run_intake

START, END = "2022-09-01 00:00:00", "2022-09-10 23:59:59"
GOOD = ["2022/09/01 00:20", "10", "8000EBD30", "10", "8000EBD30", "3697.34",
        "US Dollar", "3697.34", "US Dollar", "Reinvestment", "0"]


def make(spark, rows):
    return spark.createDataFrame(rows, RAW_SCHEMA)


def with_field(name, value):
    row = list(GOOD)
    row[RAW_COLUMNS.index(name)] = value
    return row


def reasons(rejected):
    return sorted(r.reason_code for r in rejected.collect())


def test_valid_row_is_accepted_with_types(spark):
    accepted, rejected = run_intake(make(spark, [GOOD]), START, END)
    assert accepted.count() == 1 and rejected.count() == 0
    row = accepted.first()
    assert row.amount_paid == 3697.34 and row.is_laundering == 0


def test_missing_field_is_rejected(spark):
    rows = [with_field("from_account", ""), with_field("to_bank", None)]
    _, rejected = run_intake(make(spark, rows), START, END)
    assert reasons(rejected) == ["R01_MISSING_FIELD", "R01_MISSING_FIELD"]


def test_bad_timestamp_is_rejected(spark):
    _, rejected = run_intake(make(spark, [with_field("timestamp", "not-a-date")]), START, END)
    assert reasons(rejected) == ["R02_BAD_TIMESTAMP"]


def test_bad_or_negative_amount_is_rejected(spark):
    rows = [with_field("amount_paid", "-5"), with_field("amount_received", "abc")]
    _, rejected = run_intake(make(spark, rows), START, END)
    assert reasons(rejected) == ["R03_BAD_AMOUNT", "R03_BAD_AMOUNT"]


def test_row_outside_window_is_rejected(spark):
    _, rejected = run_intake(make(spark, [with_field("timestamp", "2022/09/15 10:00")]), START, END)
    assert reasons(rejected) == ["R04_OUT_OF_WINDOW"]


def test_duplicate_keeps_first_copy(spark):
    accepted, rejected = run_intake(make(spark, [GOOD, GOOD]), START, END)
    assert accepted.count() == 1
    assert reasons(rejected) == ["R05_DUPLICATE"]


def test_no_row_is_lost(spark):
    rows = [GOOD, GOOD, with_field("amount_paid", "x"), with_field("timestamp", "2022/09/15 10:00")]
    accepted, rejected = run_intake(make(spark, rows), START, END)
    assert accepted.count() + rejected.count() == len(rows)
    assert rejected.filter("reason_code IS NULL").count() == 0
