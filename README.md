# Factory Intelligence Platform

A fault-tolerant system for monitoring factory machines in real time. Edge nodes collect machine data and stream it through a 3-broker **Kafka** cluster into a **PostgreSQL** cluster that **Patroni** keeps highly available. An analytics engine spots anomalies and predicts maintenance needs. A role-based dashboard API serves the results.

The interesting part is what happens when things break. A single command runs a demo that knocks out the network, a Kafka broker and the database primary while data is flowing, and shows the system recovering without losing any records.

> Built as the term project for a distributed systems design course. The design went through several stages (see [Design evolution](#design-evolution)); diagrams of the earlier versions are in [`docs/diagrams/early/`](docs/diagrams/early/).

**Tech:** Java 17 · Apache Kafka 3.6 · PostgreSQL + Patroni · ZooKeeper · Docker Compose · JUnit 5 / Mockito · Jackson

---

## Architecture

![C4 architecture diagram](docs/diagrams/architecture-c4.png)

| Component | Role |
|-----------|------|
| **Edge node** | Reads machine data every 500 ms and sends it to Kafka in batches. If Kafka can't be reached, it switches to offline mode and stores data in a fixed-size local buffer. |
| **Kafka cluster** | 3 brokers with replication factor 3 and min-ISR 2, so it keeps working with one broker down. |
| **Data Ingestion Service** | Reads from Kafka, checks the data, and writes it to PostgreSQL. It commits Kafka offsets only after the database write succeeds, which gives at-least-once delivery. Inserts are idempotent, so redelivered messages don't create duplicates. |
| **PostgreSQL / Patroni** | A primary and a replica with automatic failover, coordinated through ZooKeeper. |
| **Analytics Engine** | Runs on a schedule. It detects anomalies, quality drift and stale machines, and estimates how likely each machine is to need maintenance. |
| **Dashboard API** | A query API with role-based access control (ADMIN, PRODUCTION_MANAGER, SUPERVISOR, MAINTENANCE, OPERATOR). |

### Component state machines

![State machines](docs/diagrams/state-machines.png)

### Process flows

| Normal flow | Edge node loses its network |
|---|---|
| ![Normal process flow](docs/diagrams/process-flow-bpmn.png) | ![Network-loss flow](docs/diagrams/network-loss-bpmn.png) |

---

## How it handles failures

| Failure | What happens |
|---------|--------------|
| **An edge node loses connection to Kafka** | The node switches to OFFLINE and stores data in its local buffer, dropping the oldest records once the buffer is full. It retries every 30 s and sends the buffered data oldest-first when it reconnects. |
| **One Kafka broker goes down** | Kafka elects new partition leaders and keeps running on 2 brokers. With `acks=all`, the producer retries and no data is lost. |
| **The PostgreSQL primary dies** | Patroni promotes the replica. The JDBC URL lists both hosts with `targetServerType=primary`, so the driver connects to the new primary. `ConnectionPool` finds dead connections with `isValid()` and replaces them. Writes that failed mid-switch are redelivered from Kafka and inserted idempotently (`ON CONFLICT DO NOTHING`). |
| **The ingestion service crashes** | Because offsets are committed only after a successful write, the service picks up from the last committed offset when it restarts, with no gaps and no duplicates. |
| **The database slows down** | When a batch write is slow, the consumer pauses its partitions instead of leaving the group. This keeps heartbeats going and avoids a rebalance. |

---

## Quick start

**Requirements:** Docker 24+ with Compose v2, Java 17, Maven 3.8+

```bash
# 1. Start the infrastructure (ZooKeeper, 3 Kafka brokers, 2 Patroni/Postgres nodes)
docker compose up -d
docker compose ps          # wait ~30 s until everything is healthy

# 2. Build a single runnable JAR that bundles all dependencies
mvn package -q

# 3. Run the ~3 minute demo
java -jar target/fi-platform-1.0-SNAPSHOT.jar

# 4. Tear down
docker compose down -v
```

The coordinator (`Main.java`) starts the server, edge-node and dashboard programs as separate JVM processes, then runs these steps:

| Phase | What happens |
|-------|--------------|
| Warm-up | 3 edge nodes stream data → Kafka → PostgreSQL |
| Offline simulation | NODE-001 goes offline, stores data locally, reconnects and sends what it stored |
| Kafka broker failure | Stops `fi-kafka-2`. The cluster keeps running on 2 brokers, then the broker rejoins |
| Patroni failover | Stops the PostgreSQL primary. Patroni promotes the replica, the connection pool recovers and writes continue |
| Dashboard queries | Runs analytics, access-control checks, maintenance logs and system alerts |

---

## Tests

```bash
mvn test -DskipTests=false                  # 95 unit tests, no Docker needed (~1 s)
mvn test -DskipTests=false -Pintegration    # integration tests, needs the Docker stack running
```

The integration tests break the real Docker stack on purpose. They cover connection-pool recovery, a Kafka broker going down (and all brokers going down), and Patroni failover from stopping the primary to resumed writes.

---

## Project layout

```
├── docker-compose.yml          # Full infrastructure
├── docker/                     # Patroni image, configs, schema (postgres-init.sql)
├── src/main/java/com/factoryintel/
│   ├── Main.java               # Demo coordinator (starts the other programs as separate processes)
│   ├── ServerMain.java         # Ingestion service + analytics engine
│   ├── EdgeNodeMain.java       # Simulated edge nodes
│   ├── DashboardMain.java      # Dashboard queries
│   ├── AppConfig.java          # Config loader: env vars > properties file > defaults
│   ├── edgeNode/               # Kafka producer, offline buffer, state machine
│   ├── fi/system/              # Ingestion, analytics, dashboard API, connection pool
│   ├── machine/                # Machine data model
│   └── usermanagement/         # Users and role-based permissions
├── src/test/java/...           # Unit + integration tests
└── docs/diagrams/              # C4, state machine and BPMN diagrams (early/ holds stage 1–2)
```

## Configuration

All settings live in [`src/main/resources/application.properties`](src/main/resources/application.properties). Any key can be overridden with an environment variable: uppercase it and replace `.` with `_`, for example `DB_MASTER_PASSWORD=...`.

> **Note:** The credentials in this repo (`fi_secret`, the seeded `admin` / `admin123` user) are local demo defaults. Passwords are stored in plain text on purpose, to keep the prototype simple.

## Design evolution

- **Stage 1–2:** The first designs used heartbeat messages to check component health and routed messages directly between services: each edge node ran a heartbeat sender, a central heartbeat manager tracked liveness, and a message router forwarded data to ingestion. See [stage 1](docs/diagrams/early/stage1-c4.png) and [stage 2](docs/diagrams/early/stage2-c4.png) C4 diagrams and the [stage 2 process flow](docs/diagrams/early/stage2-process-flow-bpmn.png).
- **Stage 3:** Kafka replaced direct messaging. Health checks became data-driven: a machine counts as down when no data has arrived for a set time, so separate heartbeats aren't needed. The redesign also added explicit state machines for each component.
- **Stage 4 (this code):** The full implementation, with Patroni HA, a connection pool that recovers on its own, backpressure, and tests that break the real infrastructure on purpose.
