# Real-Time Stock Data Engineering Project – Kafka, Spark Streaming & Airflow

**Batch and near-real-time data processing with Kafka, Spark, Airflow, MinIO and Snowflake**

![Python](https://img.shields.io/badge/Python-3776AB?logo=python&logoColor=white) ![Kafka](https://img.shields.io/badge/Apache%20Kafka-231F20?logo=apachekafka&logoColor=white) ![Spark](https://img.shields.io/badge/Apache%20Spark-E25A1C?logo=apachespark&logoColor=white) ![Airflow](https://img.shields.io/badge/Apache%20Airflow-017CEE?logo=apacheairflow&logoColor=white) ![Snowflake](https://img.shields.io/badge/Snowflake-29B5E8?logo=snowflake&logoColor=white) ![Docker](https://img.shields.io/badge/Docker-2496ED?logo=docker&logoColor=white) ![Rights](https://img.shields.io/badge/License-All%20Rights%20Reserved-red)

**Maintainer:** Rakesh Valasala | [LinkedIn](https://www.linkedin.com/in/rakeshvalasala/)

## Overview

This portfolio project explores an end-to-end financial data platform that collects stock market observations, decouples ingestion from processing through Kafka, transforms data with Apache Spark, persists datasets in an S3-compatible object store and serves historical analytics through Snowflake.

The design combines scheduled batch ingestion with a continuously running polling-based streaming path. It demonstrates the data engineering lifecycle: ingestion, storage, transformation, orchestration and serving, along with practical considerations for partitioning, recovery, data quality and operational reliability.

The supplied implementation is a learning-oriented, production-style prototype, not a certified production deployment or a guaranteed real-time exchange feed. External market-data availability and delay depend on the provider.

## Architecture

![Reference architecture for the stock market data platform](Architecture.png)

The supplied reference image illustrates the intended platform. The following logical diagram follows the supplied scripts more closely: Kafka transports both batch and streaming records; ZooKeeper coordinates the legacy Kafka broker and is not in the data path. The Spark cluster has two configured workers, although the reference illustration depicts four. Yahoo Finance is implemented in the supplied producers; Alpha Vantage is an illustrated alternative, not an implemented connector in those scripts.

```mermaid
flowchart TD
    Y[Yahoo Finance] --> BP[Python batch producer]
    Y --> SP[Python continuous producer]
    BP --> K1[Kafka batch topic]
    SP --> K2[Kafka streaming topic]
    K1 --> BC[Python batch consumer]
    BC --> R[MinIO raw CSV]
    R --> SB[PySpark batch processor]
    SB --> P[MinIO processed Parquet]
    P --> V[Output file validation]
    V --> SF[Snowflake detailed and summary tables]
    K2 --> SS[Spark Structured Streaming]
    SS --> S[MinIO streaming Parquet]
    SS --> CP[MinIO checkpoints]
    K2 --> PC[Optional Python buffered consumer]
    PC --> RP[MinIO buffered Parquet]
    Z[ZooKeeper] -. Broker coordination .-> K1
    Z -. Broker coordination .-> K2
    A[Airflow daily DAG] -. Orchestrates .-> BP
    A -. Orchestrates .-> BC
    A -. Submits .-> SB
    A -. Checks .-> V
    A -. Orchestrates .-> SF
    PG[PostgreSQL metadata] --- A
```

Docker Compose hosts the local infrastructure; Snowflake and the market-data provider are external services. The two Kafka topics can reside on the same broker. Batch and streaming outputs are separate paths; the supplied Snowflake loader reads the batch outputs only.

## Technology stack

| Technology | Responsibility |
| --- | --- |
| Python | Producers, consumers, orchestration scripts and warehouse loading |
| Yahoo Finance / yfinance | Historical and latest available minute-level market observations |
| Apache Kafka / Confluent Platform | Message buffering, topic separation, producer-consumer decoupling |
| Apache ZooKeeper | Coordination for the supplied legacy Kafka configuration |
| Apache Spark / PySpark | Distributed batch transformations and aggregations |
| Spark Structured Streaming | Continuous Kafka ingestion, JSON parsing and checkpointed Parquet output |
| MinIO | S3-compatible storage for raw, processed and streaming datasets |
| Apache Airflow | Scheduled batch workflows, task dependencies, retries and output checks |
| PostgreSQL | Airflow metadata database |
| Snowflake | Analytical warehouse for detailed and aggregated batch data |
| Docker / Docker Compose | Local service deployment and networking |
| SQL, Pandas | Warehouse queries, Parquet loading and buffered consumer processing |

## Data sources and schema

The supplied producers retrieve one-minute observations using `yfinance`. Four example tickers are configured: `AAPL`, `GOOGL`, `MSFT`, and `AMZN`. A full 390-minute regular US trading session would yield approximately 1,560 observations across four tickers, assuming complete data. This is a theoretical input count, not a measured throughput benchmark.

| Field | Meaning |
| --- | --- |
| `ticker` | Stock symbol |
| `timestamp` | Observation timestamp |
| `open`, `high`, `low`, `close` | OHLC prices for the observation interval |
| `volume` | Reported trading volume |
| `prev_close` | Previous observation's close within the ticker's processing window |
| `price_change` | Current close minus previous observation's close |
| `price_change_pct` | Percentage change relative to previous observation's close |

Historical and streaming observations can overlap. Market hours, time zones, API rate limits, repeated observations and missing data must be considered before making financial or operational claims. Respect the provider's data access and redistribution terms.

## Batch pipeline

1. Fetch the latest available trading-day minute history for the configured tickers.
2. Publish JSON records to the `stock-market-data` Kafka topic using the ticker as the message key.
3. Consume messages and buffer up to 100 records before writing raw CSV files to MinIO.
4. Submit a PySpark batch job to the standalone Spark cluster, configured with one master and two workers.
5. Calculate previous-observation prices, absolute and percentage changes using `partitionBy`, `orderBy` and `lag` window functions.
6. Aggregate average close, maximum high, minimum low and total volume by ticker.
7. Write detailed output as ticker-partitioned Parquet and summary output as Parquet.
8. Validate that output objects exist and load detailed and summary datasets into Snowflake.

The batch job overwrites its date-specific output location. This can support repeatable processing of the same inputs, but does not by itself make the entire pipeline idempotent.

## Near-real-time pipeline

The continuous Python producer polls the latest available observations for each ticker on a configured 60-second sleep interval (plus request and processing time). It publishes to `continuous-stock-data-producer`. Spark Structured Streaming reads that topic, parses the JSON payload using a defined schema and appends ticker-partitioned Parquet files to MinIO. A durable checkpoint location stores stream progress to support restart recovery.

An alternative Python consumer buffers 10 records and writes Parquet to a separate MinIO prefix. These consumers are independent; using both does not imply that their outputs are deduplicated or merged. The supplied streaming code parses and persists observations; it does not calculate real-time windowed market aggregates or serve a live dashboard.

## Storage design

| Logical dataset | Example MinIO path | Format |
| --- | --- | --- |
| Raw batch | `stock-market-data/raw/{date}/` | CSV |
| Buffered stream (Bronze-style landing) | `realtime-stock-data/realtime/` | Parquet |
| Structured stream | `realtime-stock-data/streaming/` | Parquet, partitioned by ticker |
| Processed batch detail (Silver-style) | `stock-market-data/processed/{date}/detailed/` | Parquet, partitioned by ticker |
| Processed batch summary | `stock-market-data/processed/{date}/summary/` | Parquet |
| Stream checkpoint | `realtime-stock-data/checkpoints/` | Spark metadata |

The image labels the logical storage layers Raw, Bronze and Silver. The scripts implement parallel raw/stream landing paths and a processed batch path, not a strict sequential medallion pipeline.

## Workflow orchestration

The supplied Airflow DAG defines five sequential tasks:

```text
produce_stock_data -> consume_to_minio -> spark_batch_process
    -> check_minio_output -> load_to_snowflake
```

The intended configuration uses a daily schedule, no automatic catchup, and one retry with a five-minute delay. PostgreSQL stores Airflow's metadata; it is not the stock data warehouse. The long-running streaming job is separate from this daily DAG.

## Snowflake analytics

The supplied loader uses Python, Pandas and parameterized SQL to insert two datasets into Snowflake:

- `stock_data`: individual observations and calculated price changes.
- `stock_summary`: per-ticker batch aggregates.

Example queries (after a successful load):

```sql
SELECT ticker, COUNT(*) AS observations, MIN(timestamp) AS first_observation,
       MAX(timestamp) AS last_observation
FROM stock_data
GROUP BY ticker;

SELECT ticker, timestamp, close, price_change_pct
FROM stock_data
WHERE ticker = 'AAPL'
ORDER BY timestamp DESC
LIMIT 20;
```

The sample loader uses row-by-row inserts, not Snowflake bulk loading. A production version should use a suitable staging and bulk-load strategy, explicit trading dates, and idempotent loading keyed by the appropriate business identifiers.

## Proposed repository structure

```text
stock-market-data-platform/
├── README.md
├── LICENSE
├── Architecture.png
├── docker-compose.yml
├── requirements.txt
└── src/
    ├── producers/
    │   ├── batch_data_producer.py
    │   └── stream_data_producer.py
    ├── consumers/
    │   ├── batch_data_consumer.py
    │   └── realtime_data_consumer.py
    ├── processing/
    │   ├── spark_batch_processor.py
    │   └── spark_stream_processor.py
    └── airflow/
        └── dags/
            ├── stock_market_batch_dag.py
            └── scripts/
                ├── check_minio_file.py
                └── load_to_snowflake.py
```

This tree is a suggested organization based on the supplied examples; the repository contents have not been inspected. Adapt mounts and paths to your actual code layout.

## Local setup and execution

Prerequisites: Python, Docker Engine/Desktop with Compose, a Snowflake account and authorized access to market data. The supplied example uses Airflow 2.8.1, Confluent Platform 7.4.0, Spark 3.5.0 and PostgreSQL 13; these are reference versions, not a recommendation to use outdated images. Verify availability and compatibility before running.

1. Add the implementation scripts, Compose file and dependencies to the repository. Include a Parquet engine such as `pyarrow` and compatible Spark Kafka and Hadoop S3A connector packages.
2. Configure Snowflake credentials, MinIO access and Kafka bootstrap addresses using environment variables or an appropriate secrets mechanism. Do not commit credentials.
3. Start the local services and check their status:

   ```bash
   docker compose up -d
   docker compose ps
   ```

4. Initialize Airflow, create the Kafka topics and required MinIO buckets, and prepare the Snowflake database, schema and warehouse.
5. Install the Python dependencies in an isolated environment if running producers or consumers on the host:

   ```bash
   python -m venv .venv
   # Activate the environment using the command appropriate for your OS.
   pip install -r requirements.txt
   ```

6. Run the producers and consumers, submit Spark jobs with their compatible connector dependencies, and verify intermediate outputs before enabling the scheduled DAG.

Example local interfaces from the supplied Compose configuration:

| Service | Address |
| --- | --- |
| Airflow | `http://localhost:8080` |
| Spark master UI | `http://localhost:9090` |
| MinIO console | `http://localhost:9001` |
| Kafka host bootstrap | `localhost:9092` |
| Kafka container bootstrap | `kafka:29092` |

Host processes and containers require different service addresses. The setup steps describe the intended workflow; no end-to-end execution or compatibility validation was performed for this documentation.

## Reliability, performance and production improvements

The following items are engineering considerations and proposed improvements, not claims of completed implementation or benchmark results.

- Commit Kafka consumer offsets only after durable output writes; use deterministic output identifiers and deduplication to handle retries and replay.
- Define a bounded batch completion condition and use both count-based and time-based flushing to avoid an indefinitely running batch consumer.
- Align producer, consumer, Spark, validation and warehouse loader paths to the same logical trading date rather than mixing wall-clock dates and Airflow logical dates.
- Normalize timestamps and validate schemas, nulls, duplicates, row counts and price fields; an existence check alone does not establish data quality.
- Use a suitable long/integer type for large volume values, guard division by zero, and order window calculations deterministically.
- Tune Parquet file sizes and partition layout; measure throughput and scan efficiency before claiming improvements.
- Use durable checkpoints, explicit retries and recovery tests. Checkpointing alone does not guarantee end-to-end exactly-once delivery.
- Replace row-by-row warehouse inserts with bulk loading and idempotent merge logic; add the trading date to summary records.
- Use persistent volumes, authenticated encrypted connections, least-privilege access and a secrets manager. Avoid hardcoded credentials and unrestricted Docker socket access.
- Add pipeline monitoring, consumer lag, data freshness, runtime and cost metrics. Evaluate a supported Kafka KRaft configuration when modernizing the stack.

## Project validation checklist

- [ ] Services start successfully with the chosen versions.
- [ ] Batch and streaming Kafka topics receive expected records.
- [ ] Raw CSV and streaming Parquet outputs are readable in MinIO.
- [ ] Spark produces correct detailed and aggregated batch results.
- [ ] Airflow completes the five-task workflow for a consistent trading date.
- [ ] Snowflake row counts and values reconcile with source outputs.
- [ ] Restart, retry and duplicate-handling behavior is tested.
- [ ] Performance metrics are recorded using reproducible workloads.

## Learning outcomes

This design demonstrates API ingestion, event-driven integration, distributed data processing, batch/stream trade-offs, object storage, analytical data modeling, orchestration, and fault-recovery considerations. It is intended for technical portfolio discussion and further engineering practice, not investment advice or trading execution.

## Maintainer and acknowledgments

**Rakesh Valasala** — [LinkedIn](https://www.linkedin.com/in/rakeshvalasala/)

This portfolio documentation draws on supplied educational project material. Original tutorial code, diagrams, datasets, service logos and third-party libraries remain subject to their respective ownership and licensing terms. Preserve any required upstream notices and attribution and obtain permission before redistributing material without a compatible license. The maintainer designation does not claim authorship of third-party material.

## License

**Copyright © 2026 Rakesh Valasala. All rights reserved, for original contributions only.**

No general permission is granted to copy, modify, redistribute, republish or commercially use the maintainer's original work without prior written permission, except as permitted by applicable law or hosting-platform terms. Third-party material is excluded and remains under its own terms. See [LICENSE](LICENSE) for details.
