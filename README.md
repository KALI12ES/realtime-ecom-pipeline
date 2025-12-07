
    # Real-Time Streaming Data Lake for E-Commerce Analytics

    End-to-end **data engineering project** that simulates an e-commerce platform emitting real-time events, ingests them via **Kafka**, writes them into a **partitioned Parquet data lake**, and builds **curated analytics tables** orchestrated with **Apache Airflow**.

    > Tech focus: Kafka • Python • Parquet • Data Lake • Batch + Streaming • Airflow • Docker

    ---

    ## 🔍 Problem Statement

    Modern e-commerce platforms generate large volumes of **clickstream and transaction events**.  
    Business teams need **near real-time metrics** such as:

    - Revenue by product/country
    - Funnel conversion: page_view → add_to_cart → purchase
    - Basic aggregates for dashboards

    This project demonstrates how a Data Engineer can design and implement a **streaming + batch** pipeline to serve those analytics.

    ---

    ## 🧱 Architecture Overview

    ```mermaid
    flowchart LR
        subgraph Producers
            P1[Python Event Producer<br/>(Simulated E-Com Events)]
        end

        subgraph KafkaLayer[Kafka Cluster]
            K1[(Topic: ecom-events-raw)]
        end

        subgraph StreamProcessor[Streaming Ingestion]
            C1[Python Consumer<br/>Kafka → Parquet]
        end

        subgraph DataLake[Parquet Data Lake]
            R1[/Raw Layer<br/>data/raw/ecom_events/]
            C2[/Curated Layer<br/>data/curated/]
        end

        subgraph Analytics[Batch Analytics]
            A1[aggregate_metrics.py<br/>(Daily Revenue & Funnel)]
        end

        subgraph Orchestration[Airflow]
            D1[(DAG: ecommerce_analytics_pipeline)]
        end

        P1 --> K1
        K1 --> C1
        C1 --> R1
        R1 --> A1
        A1 --> C2
        D1 --> A1
    ```

    **Flow:**

    1. **Producer** simulates page views / add-to-cart / purchase events.
    2. Events are pushed into **Kafka** topic `ecom-events-raw`.
    3. A Python **streaming consumer** reads from Kafka and writes **partitioned Parquet**:
       - `data/raw/ecom_events/event_date=YYYY-MM-DD/*.parquet`
    4. A batch analytics job builds:
       - `daily_product_revenue.parquet`
       - `daily_funnel_metrics.parquet`
    5. **Airflow DAG** (`ecommerce_analytics_pipeline`) orchestrates the batch job on a schedule.

    ---

    ## ✨ Key Features

    - **Real-time event ingestion** using Kafka and a Python producer.
    - **Streaming consumer** that:
      - Reads Kafka messages continuously.
      - Normalizes and validates event payloads.
      - Writes partitioned **Parquet** files by `event_date`.
    - **Data Lake layout** with clearly separated **raw** and **curated** layers.
    - **Batch analytics** job that computes:
      - Daily revenue per product & country.
      - Daily funnel counts (page_view / add_to_cart / purchase).
    - **Airflow orchestration**:
      - DAG triggers the analytics job on a schedule.
      - UI to monitor runs and logs.
    - Designed for **local dev** but architected so it can be migrated to cloud / big data stack.

    ---

    ## 🛠 Tech Stack

    - **Languages:** Python, SQL (for analytics queries)
    - **Streaming / Messaging:** Apache Kafka
    - **Data Processing:** Python (pandas), batch-style analytics
    - **Storage:** Local Parquet files (data lake layout)
    - **Orchestration:** Apache Airflow (SequentialExecutor, SQLite metadata for dev)
    - **Containerization:** Docker, Docker Compose

    ---

    ## 📁 Repository Structure

    ```bash
    realtime-ecom-pipeline/
    ├─ producer/
    │  └─ event_producer.py          # Simulated e-commerce event generator
    ├─ consumer/
    │  └─ stream_to_parquet.py       # Kafka → Parquet streaming ingestion
    ├─ airflow/
    │  ├─ dags/
    │  │  ├─ ecom_analytics_dag.py   # Main analytics DAG
    │  │  └─ test_dag_yas.py         # Simple test DAG
    │  ├─ analytics/
    │  │  └─ aggregate_metrics.py    # Batch analytics for curated tables
    │  ├─ logs/
    │  └─ plugins/
    ├─ data/
    │  ├─ raw/                       # Raw partitioned events (created at runtime)
    │  └─ curated/                   # Curated analytics tables (created at runtime)
    ├─ docker-compose.yml
    ├─ requirements.txt
    └─ README.md
    ```

    ---

    ## 🚀 Getting Started

    ### 1. Prerequisites

    - **OS:** Windows / Linux / macOS
    - **Docker Desktop** installed & running
    - **Python** ≥ 3.8
    - **Git** (optional, for cloning)

    ### 2. Clone & Setup

    ```bash
    git clone <your-repo-url> realtime-ecom-pipeline
    cd realtime-ecom-pipeline

    # create and activate venv (Windows example)
    python -m venv venv
    venv\\Scripts\\activate

    # install Python dependencies
    pip install -r requirements.txt
    ```

    Example `requirements.txt`:

    ```txt
    kafka-python
    pandas
    pyarrow
    ```

    (You can add `apache-airflow` if you want to run Airflow directly on host, but the project is set up to run Airflow via Docker.)

    ---

    ### 3. Start Infrastructure (Kafka + Airflow)

    ```bash
    # from repo root
    docker compose up -d
    ```

    This starts:

    - Zookeeper  
    - Kafka broker  
    - Airflow webserver + scheduler (dev mode)

    Check services:

    ```bash
    docker compose ps
    ```

    ---

    ### 4. Start Real-Time Event Producer

    In a new terminal (with venv activated):

    ```bash
    cd realtime-ecom-pipeline
    venv\\Scripts\\activate

    python -m producer.event_producer
    ```

    You should see events like:

    ```text
    Producing events to topic 'ecom-events-raw'...
    Sent: {'event_type': 'page_view', 'user_id': 'U123', ...}
    ```

    ---

    ### 5. Start Streaming Consumer (Kafka → Parquet)

    In **another** terminal:

    ```bash
    cd realtime-ecom-pipeline
    venv\\Scripts\\activate

    python consumer\\stream_to_parquet.py
    ```

    You’ll see logs like:

    ```text
    Consuming from topic 'ecom-events-raw'...
    Writing 500 records to data/raw/ecom_events/event_date=2025-12-07/batch_....parquet
    ```

    Check the data lake:

    ```bash
    dir data\\raw\\ecom_events
    ```

    ---

    ### 6. Run Batch Analytics Job (Curated Tables)

    You can run this manually or via Airflow.

    Manual run:

    ```bash
    cd realtime-ecom-pipeline
    venv\\Scripts\\activate

    python airflow\\analytics\\aggregate_metrics.py
    ```

    Outputs:

    - `data/curated/daily_product_revenue.parquet`
    - `data/curated/daily_funnel_metrics.parquet`

    Example inspection:

    ```python
    import pandas as pd

    rev = pd.read_parquet("data/curated/daily_product_revenue.parquet")
    print(rev.head())

    funnel = pd.read_parquet("data/curated/daily_funnel_metrics.parquet")
    print(funnel.head())
    ```

    ---

    ### 7. Airflow UI

    - Open: http://localhost:8080  
    - Login:  
      - **username:** `admin`  
      - **password:** `admin`

    You’ll see:

    - `ecommerce_analytics_pipeline` DAG (hourly schedule)  
    - `yas_test_dag` (simple test DAG)

    You can trigger the DAG manually with the ▶️ button for demo purposes.

    > Note: For this dev setup, Airflow uses **SQLite** + **SequentialExecutor**.  
    > In a production deployment, this can be migrated to **PostgreSQL + CeleryExecutor/KubernetesExecutor**.

    ---

    ## 📊 Curated Outputs

    ### `daily_product_revenue.parquet`

    Columns:

    - `event_date`
    - `product_id`
    - `country`
    - `total_revenue`
    - `total_quantity`
    - `order_count`

    ### `daily_funnel_metrics.parquet`

    Columns:

    - `event_date`
    - `count_page_view`
    - `count_add_to_cart`
    - `count_purchase`

    These tables are ready for BI tools / dashboards.

    ---

    ## 🔮 Possible Extensions

    - Replace local Parquet storage with **S3 / GCS** object storage.
    - Load curated tables into **BigQuery**, **Snowflake**, or **Redshift**.
    - Add **dbt** for modeling and documentation.
    - Add **Grafana / Metabase** dashboard on top of curated tables.
    - Introduce schema registry (Avro / Protobuf) and stricter data contracts.

    ---

    ## 🧑‍💻 Author

    **Yaswanth Reddy Narravula**  
    Data Engineer / Backend Engineer  
    - LinkedIn: https://linkedin.com/in/yaswanth-reddy-2b1328215  
    - GitHub: https://github.com/KALI12ES
    """)

