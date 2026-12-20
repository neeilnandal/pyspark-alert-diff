# pyspark-alert-diff

**See what a detection-rule change does before it ships.**

Alert Diff runs the current and the proposed version of a simple risk rule over the same data in PySpark and reports, account by account, who would be newly flagged, who would be cleared, and in which segment. The release decision stays with a person; the report gives them the evidence first.

Built on synthetic data. The numbers below show the method, not real alert rates.

## Reported results (full run, 20 Dec 2026)

Data: IBM Transactions for Anti Money Laundering, HI-Small split: 5,078,345 synthetic transactions (Kaggle; data licence CDLA-Sharing-1.0, not redistributed here).

**Intake checks.** Every column is read as text and typed only after it passes; a failing row gets one reason code.

- 5,077,228 rows accepted; 1,117 rejected
- R04_OUT_OF_WINDOW: 1,108 rows dated after 10 Sep 2022, the end of the dataset's documented period. 655 of them (59%) carry the laundering label, against 0.09% inside the period. Keeping them would let a rule or model learn that "late" means "laundering", an artefact of the data generator.
- R05_DUPLICATE: 9 exact duplicate rows (first copy kept)

**Rule change v1 to v2:** minimum cross-currency share lowered from 0.6 (99.9th percentile of accounts) to 0.15 (99th percentile); nothing else changed.

**Effect on 496,973 sending accounts**

| Status | Accounts | With synthetic laundering label | Label rate |
|---|---|---|---|
| NEWLY_FLAGGED | 3,225 | 40 | 1.24% |
| CLEARED | 0 | 0 | 0.00% |
| STILL_FLAGGED | 6,051 | 137 | 2.26% |
| NOT_FLAGGED | 487,697 | 2,859 | 0.59% |

What a reviewer reads from this: the change adds 3,225 flagged accounts (53% more), about 70% of them in one segment (ACH), and the new flags carry the synthetic laundering label at about half the rate of the existing ones. No account is cleared, as expected when a threshold is only lowered. Whether that trade is worth it is the model owner's decision; the point is that it is visible before release.

Full report: `reports/diff_report.md`. Run time: 151 s on a 2-core, 8 GB GitHub Codespace (Spark local mode).

## How it works

1. **Intake** (`src/alert_diff/intake.py`): explicit schema, every column read as text, then typed; one reason code per rejected row: R01 missing field, R02 bad timestamp, R03 bad or negative amount, R04 outside the documented period, R05 exact duplicate.
2. **Account features** (`features.py`): per sending account, transaction count, distinct counterparties, share of cross-currency payments, whether any transaction carries the laundering label, and a segment (the payment format it uses most).
3. **Rule** (`rules.py`, `rules/*.json`): an account with at least `min_tx_count` transactions is flagged for FAN_OUT (many counterparties) or CROSS_CURRENCY (high cross-currency share). Thresholds live in JSON, so a rule change is a reviewable config change.
4. **Diff** (`diff.py`): both versions joined per account; each account labelled NEWLY_FLAGGED, CLEARED, STILL_FLAGGED or NOT_FLAGGED; summary by segment.

Thresholds were set from a profile of the full data (`scripts/run_profile.py`): counterparties 99th percentile = 10; cross-currency share 99th percentile = 0.15, 99.9th = 0.6.

## Run it

Python 3.11, Java 17, Spark 3.5:

    pip install -r requirements.txt
    pytest -q
    kaggle datasets download -d ealtman2019/ibm-transactions-for-anti-money-laundering-aml -f HI-Small_Trans.csv -p data/
    PYTHONPATH=src python scripts/run_profile.py data/HI-Small_Trans.csv
    PYTHONPATH=src python scripts/run_diff.py data/HI-Small_Trans.csv rules/v1.json rules/v2.json

## Tests

11 unit tests (pytest, local Spark session on small fixtures) run in GitHub Actions on every push: each intake reason code, no row lost, feature values, rule reasons, and the diff status of every account.

## Limits

- Synthetic data; the laundering label comes from the generator. Label rates here are not the precision of a real detection model.
- The rule is deliberately simple and illustrative; it is not a real anti-money-laundering rule.
- Runs in Spark local mode; not yet run on a cluster, Azure or Databricks.
- The comparison itself is easy. In a real team the value would come from agreed segments, reason codes and running the diff on every change in CI. Tools such as datacompy or Deequ could do the compare and data-quality steps.

## How it was built

I scoped the checks and the rule change, set both thresholds from my own profile of the full 5-million-row dataset, ran every stage on the full data, and tested and reviewed every file. An AI coding assistant (Claude) helped draft parts of the code.

## Licence

MIT (code). Data: CDLA-Sharing-1.0 (IBM).
