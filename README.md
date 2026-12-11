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

## Data collection (asset) catalog

`catalogs/collections_catalog.yaml` is the collection-level inventory: what a
collection is for, who owns/produces/consumes it, its grain and key fields,
retention, sensitivity, and review state. The three catalogs are deliberately
separate:

| Catalog | Answers |
|---|---|
| `data_pipelines_catalog.yaml` | Did the data arrive? (source/storage/SLA) |
| `trading_metrics.yaml` | How is the metric computed? |
| `collections_catalog.yaml` | What is this collection, who owns it, how long should it live? |

```python
from stock_data_access import (
    load_collections_catalog,
    validate_collections_registry,
    resolve_collection,
)

entries = load_collections_catalog()
errors = validate_collections_registry(load_collections_registry())  # [] = valid

entry = resolve_collection("quant_data.volume_price")
entry = resolve_collection("volume_price")  # unique bare name is allowed
```

`COLLECTIONS_CATALOG` overrides the packaged path for local experiments.

## Experiment data guardrails

Ad-hoc/exploratory writes must go to `quant_experiment`
(`EXPERIMENT_DB_NAME`), never to production databases. The helper enforces the
`exp_` prefix, owner/purpose/expiry, and writes the audit entry to
`finance.experiment_registry` (`EXPERIMENT_REGISTRY_DB`):

```python
from stock_data_access import experiment_collection

coll = experiment_collection(
    "exp_first_board_auction_features",
    owner={"repo": "quant-factor-research", "task": "scripts/probe_auction.py"},
    purpose="验证竞价特征对首板次日收益的增量",
    expires_at="2027-01-10",          # default TTL 30d, max 180d
    source_collections=["quant_data.top_list"],
)
```

Names must match `exp_<snake_case_topic>`. Expired experiments are surfaced via
the registry; they are never dropped automatically.

