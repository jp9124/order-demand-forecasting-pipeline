# Grocery Order Demand Forecasting Pipeline

An end-to-end **data engineering and machine learning pipeline** that ingests grocery order data incrementally with **PySpark**, orchestrates training and model selection with **Apache Airflow** and **Spark MLlib**, precomputes forecasts into **Redis**, and serves sub-millisecond predictions via **FastAPI**.

## Problem & Motivation

Retail and grocery fulfillment teams need hourly, category-level demand forecasts to plan inventory replenishment and picking capacity. Running distributed Spark MLlib inference on every user request introduces multi-second JVM startup overhead. This project solves both sides of the problem:

1. **Incremental ETL:** Processes only newly arrived daily order partitions by tracking a stateful watermark in Redis, avoiding redundant full-table recomputation.
2. **Automated Model Selection:** Evaluates multiple regression models (Mean Baseline, Decision Tree, Random Forest, Gradient-Boosted Trees) on a held-out test split and persists the best-performing `PipelineModel` along with evaluation metrics.
3. **Low-Latency Serving:** Batch-precomputes the full `(day_of_week, hour_of_day, category)` forecast grid into Redis and exposes it through a FastAPI REST service, cutting inference latency from seconds (direct Spark) to milliseconds (Redis cache).

## Architecture

```mermaid
flowchart LR
    A["Raw Orders CSV\n(data/sample/orders.csv)"] --> B["Day Partitioner\n(scripts/partition_orders.py)"]
    B --> C["PySpark Incremental ETL\n(unpivot & aggregate)"]
    R1[("Redis Watermark\norders:last_processed_day")] <--> C
    C --> D["Aggregated Demand\n(dow, hour, category, count)"]
    D --> E["Spark MLlib Training & Eval\n(Baseline, DT, RF, GBT)"]
    E --> F["Best PipelineModel +\nevaluation.json"]
    F --> G["Batch Grid Caching\n(7 x 24 x 134 categories)"]
    G --> R2[("Redis Prediction Cache\npred:demand:dow:hour:cat")]
    R2 --> H["FastAPI Serving Layer\n(/predict, /metrics, /health)"]

    subgraph Orchestration ["Apache Airflow (order_demand_pipeline)"]
        C
        E
        G
    end
```

## Dataset Overview

The sample dataset (`data/sample/orders.csv`) contains **5,000 grocery orders** across **134 product categories** (**53,107 total items**, averaging **10.62 items per order**):

| Metric | Value |
|---|---|
| Total orders | 5,000 |
| Product categories | 134 |
| Total items ordered | 53,107 |
| Mean basket size | 10.62 items / order |
| Peak order day | Day 0 (1,015 orders) |
| Peak order window | 10:00 – 15:00 (peaking at 14:00 with 442 orders) |
| Top categories | `fresh fruits` (5,768), `fresh vegetables` (5,762), `packaged vegetables fruits` (2,980), `yogurt` (2,172), `packaged cheese` (1,523) |

See [notebooks/eda.ipynb](notebooks/eda.ipynb) for temporal heatmaps, basket distributions, and category skew analysis.

## Modeling & Evaluation

The training pipeline (`src/ml/train.py`) builds a self-contained Spark `PipelineModel` so feature engineering is identical between training and inference:

- **Feature engineering:**
  - Cyclical sine/cosine encodings for `hour_of_day` and `day_of_week` via `SQLTransformer` (preserving wrap-around continuity from 23:00 → 00:00 and Day 6 → Day 0).
  - `StringIndexer(handleInvalid="keep")` for product `category` so unseen categories at inference time never fail.
- **Validation & model selection:**
  - 80/20 random train/test split (`seed=42`, **17,316 train rows** / **4,258 test rows**).
  - Benchmarks a **Mean Baseline**, **DecisionTreeRegressor**, **RandomForestRegressor**, and **GBTRegressor** on **RMSE**, **MAE**, and **R²**.
  - Automatically persists the lowest-RMSE `PipelineModel` to `data/models/order_demand_model` and writes the full comparison report to `data/metrics/evaluation.json` (also exposed via `GET /metrics`).

### Evaluation Results

| Model | Test RMSE ↓ | Test MAE ↓ | Test R² ↑ | Notes |
|---|---:|---:|---:|---|
| Mean Baseline | 6.7211 | 3.0564 | 0.0000 | Global training mean benchmark |
| Decision Tree (`maxDepth=10`) | 2.8087 | 1.2541 | 0.8254 | Strong single-tree baseline |
| GBT Regressor (`maxIter=40`, `maxDepth=6`) | 2.7473 | **1.2169** | 0.8329 | Lowest MAE across long-tail categories |
| **Random Forest (`numTrees=40`, `maxDepth=10`)** | **2.6860** | 1.4897 | **0.8403** | **Selected model** (lowest RMSE, −60.0% vs. baseline) |

*Takeaway:* **Random Forest** achieves the best overall RMSE (`2.6860`) and R² (`0.8403`) by reducing variance on high-volume produce categories (`fresh fruits`, `fresh vegetables`), while **GBT** achieves the lowest MAE (`1.2169`) on lower-volume long-tail aisles.

## Quickstart

### 1. Start the stack

```bash
docker compose up -d --build
```

This starts four services:
- **Redis** (`localhost:6379`) — watermark state and prediction cache
- **Spark** (`demand-spark`) — PySpark runtime for ETL, training, and tests
- **Airflow** (`http://localhost:8080`, login: `admin` / `admin`) — orchestrates `order_demand_pipeline`
- **FastAPI** (`http://localhost:8000/docs`) — prediction and metrics REST API

### 2. Simulate incoming daily order partitions

Partition the sample dataset into day-of-week drops in `data/incremental/raw/`:

```bash
# Drop days 0-2 first
python3 scripts/partition_orders.py --output-dir data/incremental/raw --days 0 1 2
```

### 3. Run the end-to-end pipeline

Open Airflow at **http://localhost:8080**, unpause and trigger **`order_demand_pipeline`**. It runs three chained tasks:
1. `incremental_etl` — aggregates days 0–2 and advances `orders:last_processed_day` in Redis to `2`.
2. `train_and_evaluate_model` — benchmarks candidate models, saves the best `PipelineModel`, and writes `data/metrics/evaluation.json`.
3. `cache_predictions_to_redis` — precomputes all `7 × 24 × 134` predictions into Redis.

To test incremental processing, drop days 3–6 and re-trigger the DAG—only days 3–6 will be processed:

```bash
python3 scripts/partition_orders.py --output-dir data/incremental/raw --days 3 4 5 6
```

### 4. Query forecasts & compare latency

**Via FastAPI (Redis-backed):**

```bash
curl "http://localhost:8000/predict?day_of_week=2&hour_of_day=14&category=fresh+fruits"
curl "http://localhost:8000/metrics"
curl "http://localhost:8000/health"
```

**CLI latency comparison (direct Spark vs. Redis cache):**

```bash
# Direct Spark MLlib inference (seconds)
docker exec demand-spark python3 -m src.ml.inference 2 14 "fresh fruits"

# Redis-cached inference (milliseconds)
docker exec demand-spark python3 -m src.ml.inference_cached 2 14 "fresh fruits"
```

## Running Tests

```bash
# Locally (standard library unittest)
python3 -m unittest discover -s tests -v

# Full suite including FastAPI tests inside the container
docker exec demand-spark pytest -v
```

## Project Structure

```text
├── airflow/
│   ├── Dockerfile                     # Arch-independent Airflow + Java + PySpark image
│   └── dags/
│       └── order_demand_pipeline.py   # End-to-end Airflow DAG (ETL -> Train -> Cache)
├── data/
│   ├── sample/orders.csv              # Sample grocery order dataset (5,000 orders)
│   └── incremental/raw/               # Drop zone for incoming daily order partitions
├── notebooks/
│   └── eda.ipynb                      # Exploratory data analysis & seasonality charts
├── scripts/
│   └── partition_orders.py            # CLI to partition orders by day of week (0-6)
├── spark/
│   └── Dockerfile                     # Stable Apache Spark 3.5.3 + Python dependencies
├── src/
│   ├── config.py                      # Environment-backed config & Redis key helpers
│   ├── etl/
│   │   ├── transformations.py         # Shared unpivot & aggregation logic
│   │   ├── full_aggregation.py        # Full-refresh Spark ETL job
│   │   └── incremental_aggregation.py # Stateful incremental Spark ETL (Redis watermark)
│   ├── ml/
│   │   ├── train.py                   # Multi-model training, evaluation & selection
│   │   ├── inference.py               # Direct Spark MLlib inference CLI
│   │   ├── cache_predictions.py       # Batch prediction grid precomputation -> Redis
│   │   └── inference_cached.py        # Low-latency Redis lookup CLI
│   └── api/
│       └── app.py                     # FastAPI serving layer (/predict, /metrics, /health)
├── tests/
│   ├── test_transformations.py        # ETL & cache key unit tests
│   ├── test_partition_orders.py       # Partitioning script unit tests
│   └── test_api.py                    # FastAPI endpoint unit tests (mocked Redis)
├── docker-compose.yml                 # One-command multi-service stack
└── requirements.txt                   # Pinned Python dependencies
```
