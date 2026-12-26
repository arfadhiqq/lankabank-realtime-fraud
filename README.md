# LankaBank Real-time Fraud Detection

Streaming fraud detection for a **synthetic** Sri Lankan bank: every card payment, ATM withdrawal and transfer is captured from the core banking database **as it happens** (CDC), streamed through Kafka, scored in real time, and raised as an alert within seconds.

> All data is generated. Fraud patterns are injected on purpose, with ground-truth labels kept separate from the detector.

## Architecture

```mermaid
flowchart LR
    G[live_stream.py<br/>card network + fraud injection] -->|INSERT| PG[(Postgres<br/>core banking<br/>wal_level=logical)]
    PG -->|WAL via replication slot| DBZ[Debezium<br/>on Kafka Connect]
    DBZ -->|CDC events| K[[Kafka<br/>lankabank.core.transactions]]
    K --> SP[Stream processor<br/>Quix Streams<br/>windowed features]
    SP --> M{Rules + ML model}
    M -->|alerts| KA[[Kafka<br/>fraud.alerts]]
    KA --> SINK[(Postgres<br/>fraud schema)]
    SINK --> GF[Grafana<br/>live dashboard]
    PG -. labels .-> EVAL[Evaluation:<br/>precision / recall]
```

## Progress

- [x] Phase 1 - Streaming stack in Docker (Postgres + Kafka KRaft + Kafka Connect + Kafka UI)
- [x] Phase 2 - CDC with Debezium + live transaction stream with fraud scenarios
- [ ] Phase 3 - Stream processor: parse CDC events, re-key by account, windowed features
- [ ] Phase 4 - Rules engine -> alerts topic -> Postgres sink
- [ ] Phase 5 - ML model (LightGBM) trained on labelled history, scored in the stream
- [ ] Phase 6 - Grafana dashboard, consumer-lag monitoring, evaluation
- [ ] Phase 7 - Tests, CI, demo

## Quick start

```bash
cp .env.example .env
bash scripts/preflight.sh     # memory, ports, other containers
make up                       # Postgres :5434, Kafka :9092, Connect :8083, Kafka UI :8085
uv sync
make seed                     # 1,000 customers, 30 days of history
make connector                # register Debezium -> snapshots existing rows into Kafka
make status                   # should say RUNNING
make stream                   # live transactions + fraud (leave running)
```
Open http://localhost:8085 → Topics → `lankabank.core.transactions` → Messages.

## Fraud scenarios

| Scenario | What the criminal does | Signal the detector should learn |
|---|---|---|
| `CARD_TESTING` | 8–15 tiny POS payments in about a minute | burst of small payments on one account |
| `ACCOUNT_TAKEOVER` | 2–3 transfers out, 15–40× the customer's usual amount | amount far above the customer's baseline |
| `ATM_CITY_HOP` | ATM withdrawals in 3 different cities within minutes | impossible travel |

About 5% of honest transactions happen outside the customer's home city (travel), so simple rules produce false positives, which is the trade-off real fraud teams manage.
