# 🛒 Real-Time Streaming Data Lake for E-Commerce Analytics

![Python](https://img.shields.io/badge/Python-3.8%2B-blue?logo=python&logoColor=white)
![Kafka](https://img.shields.io/badge/Apache_Kafka-Streaming-black?logo=apachekafka&logoColor=white)
![Airflow](https://img.shields.io/badge/Apache_Airflow-Orchestration-blue?logo=apacheairflow&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Containerized-2496ED?logo=docker&logoColor=white)
![Status](https://img.shields.io/badge/Status-Active-success)

> **End-to-end Data Engineering Project:** Simulating an e-commerce platform emitting real-time events, ingesting them via Kafka into a partitioned Parquet data lake, and orchestrating analytical transformations using Apache Airflow.

---

## 🔍 Problem Statement

Modern e-commerce platforms generate massive volumes of **clickstream and transaction events**. Business teams require immediate visibility into platform performance, but traditional batch processing often introduces too much latency.

**The Goal:** Provide near real-time metrics including:
* 💰 **Revenue Monitoring:** Sales performance by product and country.
* 📉 **Funnel Analysis:** Conversion rates (Page View → Add to Cart → Purchase).
* 📊 **Operational Dashboards:** Aggregated daily metrics.

This project demonstrates a hybrid **Streaming + Batch** architecture to ingest data continuously while performing robust batch transformations for accurate reporting.

---

## 🧱 Architecture Overview

The pipeline follows a modern **Medallion Architecture** (Raw → Curated).

```mermaid
flowchart LR
    subgraph Producers ["🚀 Producers"]
        P1["Python Event Producer<br/>(Simulates User Traffic)"]
    end

    subgraph KafkaLayer ["📨 Ingestion Layer"]
        K1[("Kafka Topic:<br/>ecom-events-raw")]
    end

    subgraph StreamProcessor ["⚡ Streaming ETL"]
        C1["Python Consumer<br/>Kafka → Parquet"]
    end

    subgraph DataLake ["💾 Data Lake (Local/S3)"]
        R1[/"🔴 Raw Layer<br/>(Partitioned Parquet)"/]
        C2[/"🟢 Curated Layer<br/>(Aggregated Analytics)"/]
    end

    subgraph Analytics ["🧠 Batch Processing"]
        A1["Pandas Transformation<br/>(Daily Revenue & Funnel)"]
    end

    subgraph Orchestration ["⏱️ Orchestration"]
        D1[("Airflow DAG:<br/>ecommerce_analytics")]
    end

    P1 -->|JSON Events| K1
    K1 -->|Stream Read| C1
    C1 -->|Write Partitioned| R1
    D1 -.->|Trigger Daily| A1
    R1 -->|Read Raw| A1
    A1 -->|Write Aggregated| C2
```

### Data Flow
1.  **Ingestion:** The **Producer** simulates user behavior (page views, cart actions, purchases) and pushes JSON events to **Kafka**.
2.  **Streaming ETL:** A **Consumer** service continuously reads from Kafka, validates schema, and writes data to the **Raw Layer** (Parquet files partitioned by `event_date`).
3.  **Batch Transformation:** An **Airflow DAG** triggers a daily job.
4.  **Analytics:** Python scripts aggregate the raw data to produce the **Curated Layer** (Daily Revenue & Funnel Metrics).

---

## ✨ Key Features

* **Real-time Ingestion:** High-throughput event handling using Apache Kafka.
* **Optimized Storage:** Uses **Parquet** (columnar storage) with date-based partitioning for efficient querying.
* **Data Lake Architecture:** Clear separation between immutable **Raw Data** and business-ready **Curated Data**.
* **Automated Orchestration:** **Apache Airflow** manages dependency resolution, retries, and scheduling.
* **Containerized Environment:** Fully Dockerized setup (Zookeeper, Kafka, Airflow) for consistent deployment.

---

## 🛠 Tech Stack

| Component | Technology | Use Case |
| :--- | :--- | :--- |
| **Language** | Python 3.8+ | Core logic, producers, consumers, analytics |
| **Streaming** | Apache Kafka | Message broker for real-time decoupling |
| **Orchestration** | Apache Airflow | Scheduling batch analytics jobs |
| **Storage** | Parquet | Columnar file format for Data Lake |
| **Infrastructure** | Docker & Compose | Container orchestration |
| **Processing** | Pandas / PyArrow | Data manipulation and aggregation |

---

## 📁 Repository Structure

```bash
realtime-ecom-pipeline/
├── airflow/
│   ├── dags/                  # Airflow DAG definitions
│   │   └── ecom_analytics_dag.py
│   └── analytics/             # Batch transformation logic
│       └── aggregate_metrics.py
├── consumer/
│   └── stream_to_parquet.py   # Kafka Consumer (Stream -> Lake)
├── producer/
│   └── event_producer.py      # Event Generator (Source)
├── data/
│   ├── raw/                   # Landing zone for partitioned events
│   └── curated/               # Gold layer for reporting
├── docker-compose.yml         # Infrastructure setup
├── requirements.txt           # Python dependencies
└── README.md
```

---

## 🚀 Getting Started

### 1. Prerequisites
* **Docker Desktop** (running)
* **Python 3.8+**
* **Git**

### 2. Setup Environment
Clone the repository and set up a virtual environment:

```bash
git clone [https://github.com/KALI12ES/realtime-ecom-pipeline.git](https://github.com/KALI12ES/realtime-ecom-pipeline.git)
cd realtime-ecom-pipeline

# Windows
python -m venv venv
venv\Scripts\activate

# Mac/Linux
python3 -m venv venv
source venv/bin/activate

# Install dependencies
pip install -r requirements.txt
```

### 3. Launch Infrastructure
Start Kafka, Zookeeper, and Airflow using Docker Compose:

```bash
docker compose up -d
```
*Wait a few moments for the services to initialize.*

### 4. Run the Pipeline

**Step A: Start the Data Producer**
Simulates users visiting the site.
```bash
python -m producer.event_producer
```

**Step B: Start the Stream Consumer**
In a new terminal, start listening to Kafka and writing to the Data Lake.
```bash
python consumer/stream_to_parquet.py
```
*You will see parquet files appearing in `data/raw/`.*

**Step C: Trigger Analytics (Airflow)**
1.  Open Airflow at [http://localhost:8080](http://localhost:8080).
2.  Login: `admin` / `admin`.
3.  Find `ecommerce_analytics_pipeline` and toggle it **ON**.
4.  Click the **Trigger DAG** (▶️) button to run the analytics immediately.

---

## 📊 Data Models (Curated)

After the pipeline runs, the following tables are available in `data/curated/`:

**1. Daily Product Revenue (`daily_product_revenue.parquet`)**
| Column | Description |
| :--- | :--- |
| `event_date` | Date of transaction |
| `product_id` | Unique Product ID |
| `total_revenue` | Sum of sales amount |
| `order_count` | Number of unique transactions |

**2. Daily Funnel Metrics (`daily_funnel_metrics.parquet`)**
| Column | Description |
| :--- | :--- |
| `event_date` | Date of activity |
| `count_page_view` | Total Page Views |
| `count_add_to_cart` | Total Cart Additions |
| `count_purchase` | Total Completed Purchases |

---

## 🔮 Future Roadmap
- [ ] Migrate local storage to **AWS S3** or **Google Cloud Storage**.
- [ ] Implement **Spark Streaming** for higher throughput processing.
- [ ] Add **Great Expectations** for data quality checks.
- [ ] Visualize curated data using **Metabase** or **Grafana**.

---

## 🧑‍💻 Author

**Yaswanth**
*Software Engineer | Backend & Data Engineering*

* [![LinkedIn](https://img.shields.io/badge/LinkedIn-Connect-blue?style=flat&logo=linkedin)](https://www.linkedin.com/in/yaswanth-reddy-narravula-dataengineer/)
* [![GitHub](https://img.shields.io/badge/GitHub-Follow-black?style=flat&logo=github)](https://github.com/KALI12ES)
