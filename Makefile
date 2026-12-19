COMPOSE := docker compose -f infra/compose/docker-compose.yml

.PHONY: up down build clean verify-fast verify test-chaos test-load dev-api dev-relay dev-worker

up:
	$(COMPOSE) up -d

down:
	$(COMPOSE) down

build:
	pnpm build

clean:
	pnpm clean

verify-fast:
	pnpm verify:fast

verify:
	pnpm verify

test-chaos:
	pnpm test:chaos

test-load:
	k6 run tests/load/baseline.js

dev-api:
	pnpm build
	@if [ -f .env ]; then \
		node --env-file=.env apps/ingestion-api/dist/server.js; \
	else \
		echo "Note: .env not found; using defaults from .env.example (copy .env.example to .env to customize)"; \
		node --env-file=.env.example apps/ingestion-api/dist/server.js; \
	fi

dev-relay:
	pnpm build
	@if [ -f .env ]; then \
		node --env-file=.env apps/outbox-relay/dist/main.js; \
	else \
		echo "Note: .env not found; using defaults from .env.example (copy .env.example to .env to customize)"; \
		node --env-file=.env.example apps/outbox-relay/dist/main.js; \
	fi

dev-worker:
	pnpm build
	@if [ -f .env ]; then \
		node --env-file=.env apps/delivery-worker/dist/main.js; \
	else \
		echo "Note: .env not found; using defaults from .env.example (copy .env.example to .env to customize)"; \
		node --env-file=.env.example apps/delivery-worker/dist/main.js; \
	fi

.PHONY: ps logs migrate psql psql-ro kafka-topics reset-infra

ps:
	$(COMPOSE) ps

logs:
	$(COMPOSE) logs -f --tail=100

migrate:
	./scripts/migrate.sh

psql:
	$(COMPOSE) exec postgres psql -U hookgrid -d hookgrid

psql-ro:
	$(COMPOSE) exec -e PGPASSWORD=readonly_pass postgres psql -U hookgrid_ro -d hookgrid

kafka-topics:
	$(COMPOSE) exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list

reset-infra:
	$(COMPOSE) down -v
