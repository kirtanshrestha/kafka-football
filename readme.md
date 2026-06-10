# Football Streaming Pipeline

A real-time streaming pipeline that simulates live football match events using Apache Kafka and persists them to Google BigQuery.
---

## Architecture

```
producer.py                 Kafka Broker              consumer_advanced.py
(simulates live      →      football-events      →    (reads events,
 match events)              topic                      tracks goals,
                                                       inserts to BigQuery)
                                                              │
                                                              ▼
                                                       Google BigQuery
                                                       dev.kafka_events
```

---

## Tech Stack

| Layer | Tool |
|---|---|
| Message Broker | Apache Kafka 7.4.0 |
| Cluster Manager | Zookeeper |
| Infrastructure | Docker |
| Consumer/Producer | Python + kafka-python |
| Cloud Warehouse | Google BigQuery |
| Language | Python 3 |

---

## Project Structure

```
kafka-football/
├── docker-compose.yml        # Kafka + Zookeeper setup
├── producer.py               # Simulates live match events
├── consumer_advanced.py      # Reads events, tracks goals, saves to BigQuery
└── README.md
```

---

## What It Does

**Producer** generates fake football match events every 2 seconds:
- Goals, yellow cards, red cards, substitutions, corners, fouls
- Random teams from top European clubs
- Random match minute and player

**Consumer** reads events in real time and:
- Tracks a live goal leaderboard per team
- Highlights goals and red cards as they happen
- Buffers 10 events and batch inserts to BigQuery

---

## Running the Pipeline

**1. Start Kafka and Zookeeper**
```bash
docker compose up -d
```

**2. Create the topic**
```bash
docker exec -it kafka-football-kafka-1 kafka-topics --bootstrap-server localhost:9092 --create --topic football-events --partitions 1 --replication-factor 1
```

**3. Install dependencies**
```bash
pip install kafka-python google-cloud-bigquery
```

**4. Set up GCP credentials**

Create a service account with BigQuery Admin role, download JSON key, save as `gcp_key.json`.

**5. Run producer and consumer in separate terminals**
```bash
# Terminal 1
python producer.py

# Terminal 2
python consumer_advanced.py
```

---

## Key Learnings

- **Batch vs streaming** — batch pipelines run on a schedule, streaming pipelines run forever reacting to events as they arrive
- **Kafka topics** — named channels where producers write and consumers read. Kafka stores every message in order with an offset
- **Offsets** — Kafka remembers where each consumer stopped reading. If consumer restarts it picks up exactly where it left off
- **Partitions and replication** — how Kafka scales and stays fault tolerant in production
- **Streaming insert limitation** — BigQuery free tier doesn't allow streaming inserts, solved using batch load every 10 events

---
