# Real-Time E-Commerce Streaming Pipeline

A real-time streaming pipeline that ingests fake e-commerce orders, processes them through Kafka, stores them in PostgreSQL, and transforms them into analytics-ready tables using dbt.

## Architecture

```
Producer → Kafka → Consumer → PostgreSQL → dbt → Analytics
```

## Tech Stack

- **Python** — producer and consumer scripts
- **Apache Kafka** — message broker for real-time event streaming
- **PostgreSQL** — relational database for storing raw and transformed data
- **dbt** — SQL transformation layer (staging + marts)
- **Docker Compose** — runs all services locally with a single command

## Project Structure

```
ecommerce-streaming/
├── docker-compose.yml
├── producer/
│   ├── producer.py
│   └── requirements.txt
├── consumer/
│   ├── consumer.py
│   └── requirements.txt
├── dbt_project/
│   └── models/
│       ├── staging/
│       │   ├── sources.yml
│       │   └── stg_orders.sql
│       └── marts/
│           └── orders_summary.sql
└── README.md
```

## How to Run

### 1. Start infrastructure

```bash
docker compose up -d
```

Wait ~20 seconds for Kafka and Postgres to be ready.

### 2. Install dependencies

```bash
python3 -m venv venv
source venv/bin/activate
pip install -r producer/requirements.txt
pip install -r consumer/requirements.txt
```

### 3. Start the producer (Terminal 1)

```bash
cd producer
python3 producer.py
```

### 4. Start the consumer (Terminal 2)

```bash
cd consumer
python3 consumer.py
```

### 5. Run dbt transformations (Terminal 3)

```bash
cd dbt_project
dbt run
```

### 6. Query the results

```bash
psql -h 127.0.0.1 -U pipeline -d ecommerce
```

```sql
SELECT * FROM orders_summary;
```

## Key Concepts

- **Kafka topic** — a named channel where producers send and consumers receive messages
- **Consumer group** — Kafka tracks read position so no message is missed or duplicated
- **Idempotency** — `ON CONFLICT DO NOTHING` makes the consumer safe to restart
- **dbt staging** — raw data is cleaned before transformation, never queried directly
- **dbt marts** — aggregated tables ready for analytics and BI tools

## Stopping the Pipeline

```bash
docker compose down

# To also delete all data volumes
docker compose down -v
```