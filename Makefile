COMPOSE := docker compose -f infra/compose/docker-compose.yml

.PHONY: up down build clean verify-fast verify test-chaos test-load dev-api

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
	pnpm build && pnpm --filter @hookgrid/ingestion-api start