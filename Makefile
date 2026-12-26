# Run `make help` to list commands.
.PHONY: help up down nuke ps logs seed connector status restart-connector topics peek stream slot psql

CONNECT := http://localhost:8083
CONNECTOR := lankabank-postgres-cdc

help:
	@grep -E "^[a-z-]+:.*##" Makefile | sed "s/:.*##/ -/"

# ---------- stack ----------
up: ## start Postgres, Kafka, Kafka Connect, Kafka UI
	docker compose up -d
	@echo "Kafka UI: http://localhost:8085   (Connect takes ~30-60 s to be ready)"

down: ## stop the stack (data kept)
	docker compose down

nuke: ## stop AND delete all data (Postgres, Kafka topics, connector offsets)
	docker compose down -v

ps: ## container status + memory use
	docker compose ps
	docker stats --no-stream --format "table {{.Name}}\t{{.MemUsage}}\t{{.CPUPerc}}"

logs: ## follow Kafka Connect logs (where CDC errors show up)
	docker compose logs -f connect

# ---------- data ----------
seed: ## 1,000 customers, 30 days of history
	cd generator && uv run python generate_initial.py --reset

stream: ## live transactions + injected fraud (Ctrl+C to stop)
	cd generator && uv run python live_stream.py

psql: ## SQL shell on the source DB
	docker exec -it rt-postgres psql -U bank -d corebank

# ---------- CDC ----------
connector: ## create OR update the Debezium connector (PUT = idempotent)
	curl -s -X PUT -H "Content-Type: application/json" \
	  --data @connectors/postgres-cdc.json $(CONNECT)/connectors/$(CONNECTOR)/config | python3 -m json.tool

status: ## is the connector RUNNING?
	curl -s $(CONNECT)/connectors/$(CONNECTOR)/status | python3 -m json.tool

restart-connector: ## restart connector + its task
	curl -s -X POST "$(CONNECT)/connectors/$(CONNECTOR)/restart?includeTasks=true"

slot: ## replication slot health: how much WAL is waiting for Debezium
	docker exec rt-postgres psql -U bank -d corebank -c \
	  "SELECT slot_name, active, pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)) AS lag FROM pg_replication_slots;"

# ---------- Kafka ----------
topics: ## list topics
	docker exec rt-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list

peek: ## print 3 raw CDC events from the transactions topic
	docker exec rt-kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
	  --topic lankabank.core.transactions --from-beginning --max-messages 3 --property print.key=true
