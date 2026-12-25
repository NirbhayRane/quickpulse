# 🛒 QuickPulse — Quick-Commerce Data Platform

![AWS](https://img.shields.io/badge/AWS-S3%20%7C%20Lambda%20%7C%20IAM-232F3E)
![Databricks](https://img.shields.io/badge/Databricks-PySpark%20%7C%20Spark%20SQL-FF3621)
![Snowflake](https://img.shields.io/badge/Snowflake-Warehouse-29B5E8)
![Airflow](https://img.shields.io/badge/Apache%20Airflow-3.4.0-017CEE)
![Python](https://img.shields.io/badge/Python-3.12-3776AB)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED)
![Power BI](https://img.shields.io/badge/Power%20BI-Dashboard-F2C811)

---

## 📌 Project Overview

**QuickPulse** is a data platform for a quick-commerce business that turns messy data into numbers the business can **trust and use**.

**Historical data** covering **customers, products, orders, deliveries, feedback, inventory and marketing** is loaded into Amazon S3 in batches and moved through **Bronze, Silver, Quarantine and Gold** layers.

**Live data** (orders, stock, deliveries, feedback, inventory, marketing, new customers and new products) is saved in MySQL, captured with **Debezium**, streamed through **Kafka** and cleaned in Databricks as they arrive.

Both meet in one **star schema** in Snowflake, which serves **KPIs** to **Power BI** dashboards and raises **early warnings** for late deliveries, stockouts and falling revenue.

**Apache Airflow** orchestrates the pipelines, and checks make sure that no rows go missing.

---

## 🎯 Business Problem

A quick-commerce business records orders, deliveries, stock and campaigns, but the raw data cannot be used for reporting because it has:

- duplicate rows
- mixed date formats and untidy text
- missing values
- impossible values, such as negative prices
- links to products and orders that do not exist

The pipeline fixes what can be proved, sets aside what cannot and loses no rows.

It then answers questions such as:

- How much is being sold, where and through which payment methods?
- Are orders delivered on time, and why are they late?
- What do customers say, and do they order again?
- Which marketing channel gives the best return?

Historical reports only show what has already happened. The business also needs to see orders as they arrive and be warned early:

- Are deliveries in a city starting to slow down?
- Is a product about to run out at a store?
- Is revenue in a city falling?

---

## 🏗️ Architecture

Historical files and live orders both move **S3 Bronze → Silver → Gold → Snowflake**, orchestrated by Apache Airflow.

```mermaid
flowchart TB
    A((Apache Airflow))

    subgraph BATCH[Historical data - batch]
        G[(GitHub CSVs)] --> L[AWS Lambda]
    end

    subgraph LIVE[Live orders]
        F[Python Faker] --> DB[(MySQL)]
        DB --> DZ[Debezium]
        DZ --> KF[[Kafka]]
        KF --> SK[S3 sink]
    end

    subgraph LAKE[Data lake - Amazon S3]
        B[(Bronze)]
        S[(Silver)]
        Q[(Quarantine)]
        ST[(Staging)]
    end

    subgraph PROC[Processing - Databricks]
        C[Transformation]
        R[Recovery]
        M[Star schema]
    end

    subgraph SERVE[Serving - Snowflake]
        W[(Gold tables)] --> K[/KPI Views/]
        W --> E[/Early warnings/]
    end

    PBI[Power BI dashboard]
    K --> PBI
    E --> PBI

    L --> B
    SK --> B
    B --> C
    C -->|valid| S
    C -->|invalid| Q
    Q --> R
    R -->|recovered| S
    S --> M
    M --> ST
    ST -->|COPY INTO / MERGE| W

    A -.-> BATCH
    A -.-> LIVE
    A -.-> PROC
    A -.-> SERVE

    classDef store fill:#e3f2fd,stroke:#1565c0,color:#0d47a1
    classDef work fill:#fff3e0,stroke:#ef6c00,color:#e65100
    classDef bad fill:#ffebee,stroke:#c62828,color:#b71c1c
    classDef out fill:#e8f5e9,stroke:#2e7d32,color:#1b5e20
    class G,DB,B,S,ST,W store
    class L,F,DZ,KF,SK,C,R,M work
    class Q bad
    class K,E,PBI out
```

### Pipeline Flow

**Historical data**

1. **Ingestion:** AWS Lambda copies the nine CSV files into `bronze/historical/` without changing them.
2. **Cleaning:** PySpark notebooks write each clean table to `silver/historical/`.
3. **Quarantine:** rejected rows go to `quarantine/historical/` with a rule number and a reason.
4. **Recovery:** rows that another table can prove are brought back.
5. **Modelling:** Spark SQL builds 5 dimensions and 6 facts into `staging/`.
6. **Warehouse:** Snowflake loads the tables with `COPY INTO`.
7. **KPIs:** KPI views are created on the gold tables.
8. **Orchestration:** Airflow runs the steps in dependency order and checks the row counts.

**Live orders**

1. **Generation:** a Python script creates live orders and everything that follows from them, such as stock changes, deliveries and feedback, and saves them in MySQL.
2. **Change capture:** Debezium reads every insert and update.
3. **Streaming:** Kafka carries the changes, and an S3 sink writes them to `bronze/streaming/`.
4. **Processing:** Auto Loader reads only the new files, removes repeats, quarantines bad events and recovers what it can.
5. **Modelling:** Spark SQL builds the live dimensions and facts into `staging/streaming/`.
6. **Loading:** Snowflake adds and updates rows with `MERGE`.
7. **Warnings:** late deliveries, stockouts and falling revenue are flagged.
8. **Dashboard:** Power BI shows the KPIs and warnings.

### Important Design Decision: Recovered Rows Are Kept Separate

Recovered rows are written to `silver/historical/recovered/`, not merged into the cleaned tables. The cleaning outputs stay untouched, so a rerun gives the same result with no duplicates. The gold step reads both.

| Layer | Location | Purpose |
|---|---|---|
| Bronze | `bronze/historical/`, `bronze/streaming/` | Raw files and change events, unchanged |
| Silver | `silver/historical/`, `silver/streaming/` | Clean and recovered rows (Parquet) |
| Quarantine | `quarantine/historical/`, `quarantine/streaming/` | Rejected rows with rule and reason |
| Staging | `staging/dimensions/`, `staging/fact/`, `staging/streaming/` | Gold files waiting to load |
| Gold | Snowflake `quickpulse.gold` | Star schema and KPI views |

---

## 🗄️ Source Tables

| Source table | Description |
|---|---|
| customers | Customer profile, address and segment |
| products | Category, brand, price and stock limits |
| stores | Store and its city |
| delivery_partners | Delivery partner, store and working status |
| orders | Order status, payment, store and delivery partner |
| order_items | Products, quantity and price per order |
| delivery_performance | Delivery times, distance and delay reason |
| customer_feedback | Rating, category and sentiment |
| stock | Current stock per store and product |
| inventory | Daily stock received and damaged |
| inventory_monthly | Monthly stock received and damaged |
| marketing_performance | Campaign spend, clicks and revenue |

---

## ⚡ Technology Stack

| Technology | Role in QuickPulse |
|---|---|
| GitHub | Source files and code |
| AWS Lambda | One-time ingestion into S3 |
| Amazon S3 | Data lake |
| AWS IAM | Least-privilege access between services |
| Python Faker | Creates new customers inside the live data generator |
| MySQL | Stores live orders and stock |
| Debezium | Captures changes from MySQL |
| Apache Kafka | Streams the changes |
| Kafka Connect | Runs Debezium and the S3 sink |
| Databricks Free Edition | PySpark cleaning and Spark SQL modelling |
| Snowflake | Warehouse and KPI views |
| Power BI | Dashboards on the KPI views |
| Apache Airflow | Orchestration |
| Docker Compose | Runs Airflow, MySQL, Kafka, Kafka Connect and Kafka UI locally |

---

## 🔥 Key Features

### 1. Batch Ingestion

- Copies the historical files byte for byte
- Stores a SHA-256 checksum with each file
- Fails if the stored size differs from the downloaded size

### 2. Change Data Capture and Streaming

- The generator creates orders, delivery updates and stock changes, using patterns from the historical data
- About 1% of live orders carry a deliberate mistake, to prove quarantine and recovery
- Debezium captures every insert and update from MySQL
- Kafka carries the changes to Amazon S3

### 3. Bronze Layer

- Private, encrypted bucket with all public access blocked
- Raw data is never edited, so it can always be reprocessed

### 4. Silver Layer

- PySpark cleaning, with one notebook per historical table
- Removes duplicate rows and repeated events
- Keeps both the event history and the latest state of live orders

### 5. Quarantine and Recovery

- Every rejected row carries a rule number and a reason
- Recovery brings back only the rows that another table can prove
- A recovery log records what happened to each row

### 6. Gold Layer

- Dimensions: customer, product, store, delivery partner and date
- Facts: orders, order items, feedback, daily inventory, monthly inventory and marketing
- A product with no brand is kept as `Unknown`, so no fact row loses its product
- Live data adds two facts: order status changes and current stock
- Orders, order items and feedback carry a `source` column: historical or live

### 7. Warehouse and KPIs

- Storage integration with a read-only IAM role
- `COPY INTO` for historical data and `MERGE` for live data
- KPI views for sales, customers, delivery, feedback, inventory and marketing

### 8. Early Warnings

| Warning | Raised when | Critical when |
|---|---|---|
| Delivery delay | A city's last 100 deliveries are 15 points below its historical on-time rate | 25 points below |
| Stockout | A store has 10 or fewer units of a product | None left |
| Revenue drop | A city's share of the last 500 orders' revenue is 35% below its historical share | 50% below |

- The views `alerts` and `kpi_pipeline_health` collect the warnings and show how fresh the data is
- Each warning shows its supporting numbers as a likely cause, not as proof

### 9. Orchestration

- Airflow runs tasks in dependency order, with retries and time limits
- Row counts are checked before and after the warehouse load

---

## 🚦 Cleaning Rules

A value is fixed only when it can be worked out with certainty from the same row or another table. No value is invented.

| Problem | Action |
|---|---|
| Date format, spaces, letter case | Fix |
| Missing order total | Fill from the order's items |
| Negative order total | Flip the sign only if the items add up to it |
| Missing delivery partner or feedback customer | Take from the order |
| Missing return on ad spend | Revenue divided by spend |
| Missing phone or damaged stock | Keep empty and flag |
| Missing brand, negative price | Quarantine |
| Order with no customer | Quarantine |
| Unknown product, negative quantity, missing unit price | Quarantine |
| Negative distance, unknown order, rating outside 1 to 5 | Quarantine |
| Negative stock, more clicks than impressions | Quarantine |
| Items, delivery and feedback of a quarantined order | Quarantine |

**Live data** follows the same rules where they apply, plus these:

| Problem | Action |
|---|---|
| The same change arrives twice | Remove, matched by its position in the MySQL binary log |
| An item, delivery or feedback arrives before its order | Wait 15 minutes, then quarantine |
| Stock below zero | Quarantine |
| Unexpected change type, such as a delete | Quarantine |

**Recovery** uses the usual price from order items, the customer named in the order's feedback, and corrections that make the items add up to the order total. For live data it repairs order items: a negative quantity or a missing price, checked against the order total.

---

## 🧪 Running the Project

### Requirements

- AWS account
- Databricks workspace
- Snowflake account
- Docker Desktop
- Power BI

### Quick Start: Historical Data

Set up the bucket, IAM roles, Lambda function, Databricks external locations and Snowflake storage integration, then import the notebooks from `scripts/` into Databricks.

Create `airflow/.env`:

```bash
AIRFLOW_UID=<your user id>
AIRFLOW_FERNET_KEY=<generated key>
AIRFLOW_JWT_SECRET=<generated secret>
POSTGRES_PASSWORD=<local password>
QUICKPULSE_NOTEBOOK_ROOT=<Databricks folder with the notebooks>
```

Start Airflow:

```bash
cd airflow
docker compose up -d
```

Add the connections `aws_default`, `databricks_default` and `snowflake_default` at `http://localhost:8080`, then run the DAG:

```bash
docker compose exec airflow-scheduler airflow dags unpause quickpulse_batch
docker compose exec airflow-scheduler airflow dags trigger quickpulse_batch
```

### Quick Start: Live Data

1. Create `docker/.env` from `docker/.env.example`, then start the services:

```bash
docker compose -f docker/docker-compose.yaml up -d
```

2. Load the master data and the starting stock (stock after the Debezium source is registered):

```bash
python generator/load_master.py <folder with the cleaned CSV files>
curl -X PUT -H 'Content-Type: application/json' --data @docker/connectors/mysql-source.json localhost:8083/connectors/qp-mysql-source/config
curl -X PUT -H 'Content-Type: application/json' --data @docker/connectors/s3-sink.json localhost:8083/connectors/qp-s3-sink/config
python generator/load_stock.py
```

3. Create live data, and stop it with Ctrl+C. Add `--problems` to build in slow deliveries, a stockout and a revenue drop:

```bash
python generator/orders.py <folder with the cleaned CSV files> --every 5
```

4. Run the notebooks in `scripts/silver/streaming/`, `scripts/quarantine/streaming/` and `scripts/gold/streaming/`.
5. Load Snowflake and create the warnings:

```bash
snow sql -f scripts/snowflake/live_setup.sql
snow sql -f scripts/snowflake/live_merge.sql
snow sql -f scripts/snowflake/warning_views.sql
```

A rerun of the historical load replaces the Snowflake tables, so run `live_setup.sql` and `live_merge.sql` again afterwards.

---

## 📊 Results

**Historical data**

| Table | Raw rows | Silver | Quarantine |
|---|---|---|---|
| customers | 2,510 | 2,500 | 0 |
| products | 271 | 268 | 2 |
| orders | 20,066 | 19,929 | 71 |
| order_items | 49,936 | 48,768 | 920 |
| delivery_performance | 20,080 | 19,849 | 151 |
| customer_feedback | 6,024 | 5,928 | 72 |
| inventory | 189,485 | 187,220 | 1,510 |
| inventory_monthly | 6,241 | 6,148 | 62 |
| marketing_performance | 2,008 | 1,992 | 8 |
| **Total** | **296,621** | **292,602** | **2,796** |

Sample KPIs:

| KPI | Value |
|---|---|
| Orders | 19,952 |
| Revenue | ₹7,942,424 |
| Average order value | ₹398.08 |
| On-time delivery rate | 68.64% |
| Repeat purchase rate | 86.52% |
| Most common payment method | UPI (54.66%) |
| Most common delay reason | Traffic (44.17%) |

A full Airflow run completed all 26 tasks in about 26 minutes.

**Live data**, from a test run with the built-in problems switched on:

| Measure | Value |
|---|---|
| Live orders | 907 |
| Live revenue | ₹527,337 |
| Order items | 2,451 |
| Match between MySQL and Snowflake | Orders, revenue, items and stock |

| Built-in problem | Warning raised |
|---|---|
| Slow deliveries in Pune | Delivery delay, critical |
| One product not restocked in Bangalore | Stockout at three stores |
| Fewer orders in Hyderabad | Revenue drop, critical |

---

## 🔗 Service Endpoints

| Service | Location | Used for |
|---|---|---|
| Airflow | `http://localhost:8080` | Pipeline runs |
| Kafka UI | `http://localhost:8081` | Topics and messages |
| Kafka Connect | `http://localhost:8083` | Debezium and S3 sink |
| MySQL | `localhost:3306` | Live orders, viewed in MySQL Workbench |
| Data lake | `s3://quickpulse-datalake/` | Bronze, Silver, Quarantine and Staging |
| Warehouse | Snowflake `quickpulse.gold` | Gold tables, KPI views and warnings |

---

## 📂 Repository Structure

```text
quickpulse/
├── airflow/
│   ├── Dockerfile
│   ├── docker-compose.yaml
│   └── dags/quickpulse_batch.py
├── docker/                    MySQL, Kafka, Connect and connector settings
├── generator/                 master data, stock and live data scripts
├── lambda/ingest.py
├── raw_data/                  9 CSV files
└── scripts/
    ├── silver/
    │   ├── historical/        cleaning notebooks
    │   └── streaming/         live notebooks
    ├── quarantine/
    │   ├── historical/        recovery notebook
    │   └── streaming/         live recovery notebook
    ├── gold/
    │   ├── dimensions/        historical
    │   ├── fact/              historical
    │   └── streaming/         live dimensions and facts
    ├── checks/                count check notebook
    └── snowflake/             table load, KPI views, live merge and warnings
```

---

## ✅ Validation

### Historical data

The DAG fails if rows go missing:

- **Before the load:** raw rows without duplicates equal Silver plus quarantine, and Gold equals Silver plus recovered rows.
- **After the load:** every Snowflake table has the same rows as its staging files.

A quick check in Snowflake:

```sql
SELECT COUNT(*), SUM(order_total) FROM quickpulse.gold.fact_orders;   -- 19952, 7942424.00
SHOW VIEWS LIKE 'KPI%' IN SCHEMA quickpulse.gold;                     -- KPI views
```

### Live data

- **Counts:** MySQL, the live gold files and Snowflake are compared by rows and totals.
- **Pipeline health:** a view shows the live orders loaded and the age of the newest change.
- **Safe reruns:** `MERGE` updates existing rows, so loading the same data twice adds nothing.

---

## 🧩 Implementation Challenges and Solutions

### Historical data

| # | Challenge | Solution |
|---|---|---|
| 1 | Date parsing failed on a second date format | `try_to_date`, which returns empty instead of failing, so the second format is tried |
| 2 | Schema inference read phone numbers as numbers and dropped the `+` | The `+` is added back, found while checking the output |
| 3 | Some order totals were negative, which no rule covered | The sign is flipped only when the order's items add up to the same amount |
| 4 | Flipping negative stock gave wrong values in many rows | Those rows stay in quarantine |
| 5 | A quarantined product was still used by order items and inventory | It is in `dim_product` with the brand `Unknown` |
| 6 | Delivery minutes are negative for early deliveries | The KPI became the average delay of late orders |
| 7 | Some items point to products that do not exist | They are quarantined, so revenue by category is lower than order revenue by that amount |

### Live data: design challenges

| # | Challenge | Handled by |
|---|---|---|
| 1 | The same change can arrive more than once | Removing repeats by their position in the MySQL binary log |
| 2 | An item can arrive before its order | Holding it for 15 minutes before quarantine |
| 3 | Plain files cannot update a row in place | Keeping every change as history and rebuilding the latest state |
| 4 | Loading the same data twice | `MERGE`, which updates rows that already exist |
| 5 | Stock and order must stay consistent | Saving both in one MySQL transaction |
| 6 | The S3 sink failed when it renamed topics itself | Debezium renames the topics before they reach Kafka |
| 7 | The S3 sink wrote some records twice | Silver removes them by their binary log position |
| 8 | Starting stock would not reach Kafka if loaded first | It is loaded after Debezium starts |
| 9 | Live data had no earlier days to compare revenue with | Each city's share of revenue is compared with its historical share |
| 10 | A city with few orders raised false warnings | The warnings look at more orders, and the revenue limit is higher |

---

## 🔐 Security and Usage Notes

### Historical data

- Each service has its own role or user: Lambda writes only under `bronze/`, Snowflake reads only `staging/`, and the Airflow user can only run the ingestion function.
- Snowflake is accessed with a key pair.
- No keys, tokens or passwords are stored in the repository.

### Live data

- The S3 sink has its own user, which can only write to `bronze/streaming/`.
- Debezium uses a MySQL user with only the rights it needs to read changes.
- MySQL, Kafka and Kafka Connect run locally and are not exposed to the internet.
- Passwords and access keys are kept in local `.env` files that Git ignores.

### Usage

- The setup is for local development, not production.
- The Airflow web server listens only on the local machine.

---

## 👨‍💻 Author

**Nirbhay Rane**

- GitHub: [github.com/NirbhayRane](https://github.com/NirbhayRane)
- LinkedIn: [linkedin.com/in/nirbhayrane](https://www.linkedin.com/in/nirbhayrane/)
- Email: [nirbhaynrane@gmail.com](mailto:nirbhaynrane@gmail.com)
