# **SENG550_Assignment1**
| File/Directory | Details|
|----------------|---------------------------------------|
| `airflow/ and spark/`      | Contains dockerfiles for Airflow and Spark|
| `airflow/dags`      | Contains DAG files for Parts 2 (incremental_dag.py), 3 (train_model_dag.py), and 4 (cache_predictions_dag.py)|
| `data/incremental/raw`      | Placeholder for adding files for Incremental Data Aggregation (Part 2)|
| `processing/full`      | Contains Spark file for Normal Data Aggregation (Part 1)|
| `processing/incremental`      | Contains Spark file for Incremental Data Aggregation (Part 2)|
| `processing/ml`      | Contains ML files for Machine Learning with Spark (Part 3, with inference.py, train.py) and Predictions and Redis Integration (Part 4, with inference_cached.py, cache_predictions.py)|
| `orders.csv.csv`      | The original dataset|
| `docker-compose.yml`      | Runs all of the docker containers|
| `part0.py`      | Code that splits that dataset by day of week|
| `parts/`      | For presenting parts in their own directories|
| `README.md`      | hi|



# **Assignment 3 – Setup & Execution Guide**

## **Pre-Setup**

* `data` should only have:

  ```
  /incremental/raw
  ```

  (an empty directory)

* Stop docker:

  ```bash
  docker compose down
  ```

* Start docker:

  ```bash
  docker compose up -d --build
  ```

---

## **Part 0**

Run:

```bash
python3 part0.py
```

`data/raw` should show up.

---

## **Part 1**

Go to spark container:

```bash
docker exec -it spark-container bash
```

Run the python script in that container:

```bash
python3 /opt/processing/full/aggregate_orders.py
```

`data/processed/orders.csv` should show up.

---

## **Part 2**

Go to airflow container (exit out of spark container):

```bash
docker exec -it airflow-container bash
```

Set up user:

```bash
airflow db migrate
airflow users create --username admin --password admin --firstname admin --lastname user --role Admin --email admin@example.com
```

Run airflow scheduler and webserver:

```bash
airflow scheduler &
airflow webserver
```

Open Airflow UI at **[http://localhost:8080](http://localhost:8080)**
Sign in as **admin** with password **admin**

Unpause `incremental_aggregation`

Add files to:

```
data/incremental/raw/
```
*(ex. Add 0–2, then 3–6)*

and it should output to:

```
data/incremental/processed/orders.csv
```


### **To demonstrate Redis logic (in a new shell):**

```bash
docker exec -it assignment3-redis-1 bash
redis-cli
GET orders:last_processed_day
DEL orders:last_processed_day
GET orders:last_processed_day
```

A new file should output from:

```
data/incremental/processed/orders.csv
```

with all of the data.

---

## **Part 3**

Unpause `ml_training_pipeline` in **[http://localhost:8080](http://localhost:8080)**.
`data/models` should come up after a run.

In another shell (exit out of redis container):

```bash
docker exec -it airflow-container bash
```

To run inference, ex:

```bash
python3 /opt/processing/ml/inference.py 2 14 "bakery desserts"
```

---

## **Part 4**

Unpause `cache_predictions_pipeline`.
Wait until a run is finished.

In the same shell you ran the inference code with:

```bash
python3 /opt/processing/ml/inference_cached.py 2 14 "bakery desserts"
```
