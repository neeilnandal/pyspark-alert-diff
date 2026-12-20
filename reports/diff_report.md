# Alert Diff report: v1 -> v2

Synthetic data (IBM Transactions for Anti Money Laundering, HI-Small). The counts show the method, not real alert rates. The release decision stays with the model owner.

## Intake
- Rows read: 5,078,345; accepted: 5,077,228; rejected: 1,117
- R04_OUT_OF_WINDOW: 1,108
- R05_DUPLICATE: 9

## Rule change
- min_cross_currency_share: 0.6 -> 0.15

## Effect on 496,973 accounts
| Status | Accounts | With synthetic laundering label | Label rate |
|---|---|---|---|
| NEWLY_FLAGGED | 3,225 | 40 | 1.24% |
| CLEARED | 0 | 0 | 0.00% |
| STILL_FLAGGED | 6,051 | 137 | 2.26% |
| NOT_FLAGGED | 487,697 | 2,859 | 0.59% |

## Changed accounts by segment (most-used payment format)
| Segment | Status | Accounts | With synthetic laundering label |
|---|---|---|---|
| ACH | NEWLY_FLAGGED | 2,274 | 33 |
| Bitcoin | NEWLY_FLAGGED | 120 | 0 |
| Cash | NEWLY_FLAGGED | 18 | 0 |
| Cheque | NEWLY_FLAGGED | 734 | 7 |
| Credit Card | NEWLY_FLAGGED | 77 | 0 |
| Wire | NEWLY_FLAGGED | 2 | 0 |

Run time: 151 s on a 2-core, 8 GB machine (Spark local mode).
