<div align="center">

# ✈️ SkyWatch

**A real-time global flight tracking and event-detection platform.**

Live aircraft positions in, meaningful events out: geofence breaches, holding patterns, and anomalies.

![Python](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white)
![FastAPI](https://img.shields.io/badge/FastAPI-009688?logo=fastapi&logoColor=white)
![Kafka API](https://img.shields.io/badge/Kafka_API-Redpanda-231F20?logo=apachekafka&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostGIS_+_TimescaleDB-4169E1?logo=postgresql&logoColor=white)
![RabbitMQ](https://img.shields.io/badge/RabbitMQ-FF6600?logo=rabbitmq&logoColor=white)
![Redis](https://img.shields.io/badge/Redis-DC382D?logo=redis&logoColor=white)
![Status](https://img.shields.io/badge/status-in_development-orange)

</div>

---

## 📌 What it does

SkyWatch ingests live ADS-B state vectors (position, altitude, speed, heading, vertical rate), keeps both a live picture and a complete history, and runs detectors over the stream:

| | Capability |
|---|---|
| 🗺️ | Live map with current positions and trails |
| 🚧 | **Geofence alerts** when aircraft enter or leave watched zones |
| 🔄 | **Holding-pattern detection** from sustained turning at steady altitude |
| ⚠️ | **Anomaly detection**: emergency squawks, rapid descents, impossible position jumps, signal loss |
| 🔔 | **Reliable notifications** with retries and dead-lettering |
| ⏪ | **Replay**: re-run recorded traffic at 10-50x speed to test detectors and measure throughput |

## 🧠 The engineering problems it demonstrates

- **Polling within a hard rate limit.** The free OpenSky tier meters requests in credits, so a budget-aware scheduler decides which regions to poll, and how often.
- **Deduplication.** The upstream API repeats unchanged states, and retries can repeat messages; each position is stored once.
- **Delivery guarantees.** At-least-once processing: offsets are committed only after the output is safely written, and every consumer tolerates replays.
- **Ordering and partitioning.** Messages are keyed by aircraft so each plane's updates stay in order.
- **Spatial indexing.** PostGIS and GiST indexes for zone checks and bounding-box queries.
- **Time-series storage.** TimescaleDB hypertables with compression and retention.
- **Failure handling.** Idempotent consumers, dead-letter queues, replayable history.

## 🔄 How it works

```mermaid
flowchart LR
    SRC["🛰️ OpenSky API<br/>or replay generator"] --> POLL["⏱️ Credit-aware poller"]
    POLL --> RAW[["flights.raw"]]
    RAW --> NORM["🧹 Normalize + dedupe"]
    NORM --> POS[["flights.positions"]]
    POS --> STORE["💾 Storage writer"]
    POS --> DET["🔍 Detectors"]
    POS --> LIVE["📡 Live feed"]
    STORE --> DB[("PostGIS + TimescaleDB")]
    DET --> EVT[["flights.events"]]
    EVT --> ALERT["📬 RabbitMQ alert workers"]
    DB --> API["⚡ FastAPI"]
    LIVE --> MAP["🗺️ Live map"]
    API --> MAP
```

## 🧰 Stack

| Tool | Role |
|---|---|
| **FastAPI** | Query API, WebSocket/SSE live feed |
| **Redpanda (Kafka API)** | The position stream: replay, partitioning, consumer groups |
| **RabbitMQ** | Alert delivery with retries and DLQ |
| **PostgreSQL + PostGIS + TimescaleDB** | Spatial queries, time-series history, continuous aggregates |
| **Redis** | Dedupe keys (in use), hot "current positions" cache (planned) |
| **uv · pytest · ruff** | Tooling |

Design decisions are recorded in [`docs/adr`](docs/adr).

## 🗺️ Roadmap

- [x] **Step 1:** Infrastructure and project skeleton with dependency health checks
- [x] **Step 2:** Database schema (PostGIS + TimescaleDB) and migrations
- [x] **Step 3:** OpenSky client: OAuth2, credit tracking, state-vector parsing
- [x] **Step 4:** Credit-aware poll scheduler publishing to Kafka
- [x] **Step 5:** Normalizer and deduplication, with a dead-letter topic
- [ ] **Step 6:** Storage writer: batch inserts and current-state upserts
- [ ] **Step 7:** Query API: bounding box, aircraft history, trails
- [ ] **Step 8:** Live map over WebSocket/SSE
- [ ] **Step 9:** Geofences and alert delivery
- [ ] **Step 10:** Holding-pattern and anomaly detection
- [ ] **Step 11:** Replay generator and load testing
- [ ] **Step 12:** Observability, CI, containerized services

## 🚀 Getting started

**Requirements:** Python 3.12, [uv](https://docs.astral.sh/uv/), Docker Desktop, and a free [OpenSky](https://opensky-network.org) account (an API client ID and secret; without them the poller runs in a much slower anonymous mode).

```bash
# 1. Configure and start the infrastructure
cp .env.example .env         # then add your OPENSKY_CLIENT_ID / OPENSKY_CLIENT_SECRET
docker compose up -d
docker compose ps            # wait until everything is "healthy"

# 2. Install dependencies and create the database schema
uv sync
uv run alembic upgrade head

# 3. Run the API
uv run uvicorn skywatch.main:app --reload
```

Then open:

- `http://localhost:8000/health/ready`: every dependency should report `ok`
- `http://localhost:8000/docs`: interactive API docs
- `http://localhost:8088`: Redpanda Console
- `http://localhost:15673`: RabbitMQ management (`skywatch` / `skywatch`)

> Never commit `.env`: it holds your OpenSky credentials and is already in `.gitignore`.

### Run the pipeline

Each service is a separate process. Use one terminal per service:

```bash
uv run python -m skywatch.services.poller       # OpenSky -> flights.raw
uv run python -m skywatch.services.normalizer   # flights.raw -> flights.positions (+ flights.dlq)
uv run python -m skywatch.services.writer       # flights.positions -> PostGIS + TimescaleDB
```

Check that data is flowing:

```bash
docker compose exec redpanda rpk topic consume flights.positions -n 3
docker compose exec redpanda rpk topic consume flights.dlq -n 3   # empty is good
```

The poller spreads a daily credit budget evenly across the day (about 4,000 credits for a
standard account, 400 anonymous), so leave it running without worrying about the limit.
See [ADR 0003](docs/adr/0003-pace-polling-to-the-credit-budget.md).

### Query API

With the pipeline running, the API serves what the writer has stored (interactive docs at
`http://localhost:8000/docs`):

| Endpoint | Returns |
|---|---|
| `GET /v1/aircraft?bbox=west,south,east,north` | Live aircraft as GeoJSON, ready for a map |
| `GET /v1/aircraft/nearby?lat=&lon=&radius_km=` | Aircraft within a radius, nearest first |
| `GET /v1/aircraft/{icao24}` | Latest position of one aircraft |
| `GET /v1/aircraft/{icao24}/history?start=&end=` | Stored positions in a time window |
| `GET /v1/aircraft/{icao24}/trail?minutes=30` | Recent path as a GeoJSON LineString |
| `GET /v1/stats` | How many aircraft are tracked right now |
| `GET /v1/stream?bbox=` | Live position updates (Server-Sent Events) |

```bash
curl "http://localhost:8000/v1/aircraft/nearby?lat=48.85&lon=2.35&radius_km=100"
```

### Live map

Open **`http://localhost:8000/map`** with the pipeline running. Aircraft appear on a map and
move as new positions arrive; click one for its details and the last hour of its path.
Aircraft are coloured by altitude. The page loads a snapshot from the query API, then follows
a Server-Sent Events stream (`GET /v1/stream?bbox=west,south,east,north`) limited to the area
you are looking at. Map tiles and the Leaflet library load from the internet.

### Kafka topics

| Topic | Contents | Key |
|---|---|---|
| `flights.raw` | One message per aircraft, exactly as polled | `icao24` |
| `flights.positions` | Validated, cleaned, deduplicated positions | `icao24` |
| `flights.dlq` | Rejected messages with the reason and the original bytes | original key |

### Tests and linting

```bash
uv run pytest
uv run ruff check .
```

## 📡 Data and attribution

Flight data comes from [The OpenSky Network](https://opensky-network.org). The free API is for research and non-commercial use, so this project is a technical demonstration. **It is not for navigation, air-traffic, or safety-critical use.**

## 📄 License

To be decided.