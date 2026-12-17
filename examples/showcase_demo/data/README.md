# Demo Dataset

`btc_usd_daily_2024.csv` is a static snapshot of daily BTC-USD candles used by the showcase demo.

| Field | Value |
|---|---|
| Symbol | BTC-USD |
| Source | Yahoo Finance chart API (`query1.finance.yahoo.com/v8/finance/chart`) |
| Window | 2024-01-01 to 2024-12-31 (end exclusive) |
| Rows | 366 trading days |
| Retrieved | 2026-12-17 |
| Columns | `date,open,high,low,close,volume` |

The snapshot is committed so the demo runs offline and deterministically. Refresh it with:

```bash
python3 examples/showcase_demo/fetch_data.py
```

Yahoo Finance data is provided for personal and educational use; check Yahoo's terms before redistributing it.
