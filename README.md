# stock-data-access

Reusable stock price data access layer for Mongo-backed OHLCV and minute bars.

## Install

```bash
pip install -e /home/shuyolin/trading/data-access-lib
```

## Environment

Set Mongo connection via env vars or pass a `db` explicitly.

- `MONGO_URI` (default: `mongodb://localhost:27017`)
- `MONGO_DB` (default: `finance`)

## Usage

```python
from stock_data_access import StockPriceDataAccess

loader = StockPriceDataAccess(minute=True)  # or minute=False
pm = loader.fetch_batch(["300722"], "202511010930", "202511301500")
frame = loader.fetch_frame(["300722"], "202511010930", "202511301500")
names = loader.fetch_names(["300722"])  # {"300722": "<name>"}
```

## Trading metric registry

`catalogs/trading_metrics.yaml` is the shared caliber registry for
trading/research metrics (definition, facts, dimensions, denominators,
additivity constraints, quality checks, standards). It is separate from
`data_pipelines_catalog.yaml`: the latter answers "did the data arrive?",
the former answers "how is the metric computed?".

```python
from stock_data_access import (
    load_metrics_registry,
    validate_metrics_registry,
    resolve_metric,
)

registry = load_metrics_registry()
errors = validate_metrics_registry(registry)  # [] = valid

metric = resolve_metric("综合评分")       # canonical: stock_composite_score
metric = resolve_metric("北向成交额")     # canonical: northbound_turnover
```

`TRADING_METRICS_CATALOG` overrides the packaged path for local experiments.
Deprecated aliases (e.g. 「北向净流入」) are rejected by default: they must
not silently resolve to `northbound_turnover`, which is **成交额**, not net flow.
