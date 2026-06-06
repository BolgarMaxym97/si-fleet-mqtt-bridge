.PHONY: up down logs topics consume consume-dlq dql metrics dev-sync dev-bridge dev-emulator test

up:                 ## Build + start infra and both services
	docker network create fleet-shared 2>/dev/null || true
	docker compose up --build -d

down:
	docker compose down

logs:               ## Tail bridge + emulator
	docker compose logs -f bridge emulator

topics:             ## Create the topics with partitions (key=vehicle_id => per-vehicle order)
	docker compose exec kafka kafka-topics.sh --bootstrap-server localhost:9092 \
		--create --if-not-exists --topic vehicle.pings --partitions 6 --replication-factor 1
	docker compose exec kafka kafka-topics.sh --bootstrap-server localhost:9092 \
		--create --if-not-exists --topic vehicle.pings.dlq --partitions 1 --replication-factor 1

consume:            ## See pings landing in Kafka
	docker compose exec kafka kafka-console-consumer.sh --bootstrap-server localhost:9092 \
		--topic vehicle.pings --property print.key=true --max-messages 10

consume-dlq:        ## See dead-lettered (malformed) messages
	docker compose exec kafka kafka-console-consumer.sh --bootstrap-server localhost:9092 \
		--topic vehicle.pings.dlq --property print.key=true --max-messages 10

metrics:            ## Bridge Prometheus metrics
	curl -s http://localhost:9100/metrics | grep -E '^(mqtt_|bridge_)'

# ---- host-side dev (run code on your machine, infra in Docker) ----
dev-sync:
	uv sync

dev-bridge:
	uv run python -m fleet_bridge

dev-emulator:
	uv run python -m emulator

test:
	uv run pytest -q
