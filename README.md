# HookGrid

> **Motor distribuído multi-tenant de entrega de webhooks**, construído em Node.js + TypeScript sob arquitetura de **monólito modular com deploy independente**, projetado para confiabilidade (*zero dual-write*, entrega *at-least-once*, idempotência sob concorrência) e segurança outbound (*HMAC-SHA256 com rotação sem downtime* e *defesa anti-SSRF com DNS pinning*).

![Node.js](https://img.shields.io/badge/Node.js-%3E%3D22-339933?logo=node.js&logoColor=white)
![TypeScript](https://img.shields.io/badge/TypeScript-Strict-3178C6?logo=typescript&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-4169E1?logo=postgresql&logoColor=white)
![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-3.9%20KRaft-231F20?logo=apachekafka&logoColor=white)
![Fastify](https://img.shields.io/badge/Fastify-5-000000?logo=fastify&logoColor=white)
![Vitest](https://img.shields.io/badge/Tests-Vitest%20%2B%20Testcontainers%20%2B%20fast--check-6E9F18?logo=vitest&logoColor=white)

---

## Por que este projeto existe?

Entregar webhooks em produção é um problema clássico de sistemas distribuídos que parece simples na superfície ("fazer um `POST` HTTP"), mas falha silenciosamente quando ganha escala:

- **Perda ou duplicação de eventos (*dual-write*):** gravar no banco e publicar na fila separadamente abre janelas de inconsistência em crashes ou quedas de rede.
- **Retentativas concorrentes de clientes:** dois requests simultâneos com a mesma chave de idempotência podem gerar cobranças ou notificações duplicadas.
- **Destinos não confiáveis (SSRF & DoS):** URLs cadastradas por tenants podem apontar para `127.0.0.1`, metadata de cloud (`169.254.169.254`), fazer *DNS rebinding*, redirecionar (`302`) para a rede interna ou devolver respostas gigantes para causar OOM no worker.
- **Rotação de segredo sem downtime:** trocar a chave HMAC de um endpoint sem uma janela de sobreposição quebra a verificação no cliente durante a transição.
- **Esgotamento de pool de banco:** segurar transações PostgreSQL abertas enquanto se espera um endpoint externo responder derruba toda a plataforma quando um único cliente fica lento.

O **HookGrid** foi construído para atacar cada um desses problemas com decisões arquiteturais explícitas (documentadas em ADRs), fronteiras verificadas automaticamente em build e testes de integração contra infraestrutura real.

---

## Destaques de Engenharia

| Pilar | Como foi resolvido no HookGrid |
| :--- | :--- |
| **Zero Dual-Write (Outbox Transacional)** | `POST /events` grava `events` + `deliveries` + `outbox` em uma **única transação PostgreSQL** antes de retornar `HTTP 202`. |
| **Escalabilidade do Relay** | `apps/outbox-relay` lê lotes com `FOR UPDATE SKIP LOCKED` sobre o índice parcial `idx_outbox_pending_poll`, permitindo múltiplas réplicas concorrentes sem dupla reivindicação. |
| **Idempotência Concorrente** | Índice único parcial `(tenant_id, idempotency_key)` + `INSERT ... ON CONFLICT DO NOTHING` + hash SHA-256 sobre JSON canonicalizado deterministicamente (`202` replay lógico ou `409 IDEMPOTENCY_CONFLICT`). |
| **Defesa Anti-SSRF Real** | Resolução DNS **única** (`verbatim`), bloqueio de faixas privadas/CGNAT/loopback/link-local/metadata/IPv4-mapped/NAT64/ULA/Teredo/6to4 em **todos** os registros retornados, **DNS pinning** via `undici.Agent` (`connect.lookup`), zero redirects (`3xx` → DLQ) e leitura de resposta em stream com corte imediato (`MAX_RESPONSE_BYTES`). |
| **Autenticidade & Rotação HMAC** | Assinatura `HMAC-SHA256` sobre `${timestamp}.${rawBody}` no header `X-HookGrid-Signature: v1=<hex>[,v1=<prev_hex>]`, verificação em tempo constante (`timingSafeEqual`), janela de rotação via `POST /endpoints/:id/rotate-secret` e segredos cifrados em repouso com **AES-256-GCM**. |
| **Banco Isolado do I/O Externo** | O worker faz claim (`ENQUEUED → DELIVERING`) e **commita a transação antes** de abrir a conexão HTTP externa; o resultado grava uma nova transação curta atualizando `deliveries` e inserindo em `delivery_attempts`. |
| **Rastreabilidade W3C** | Propagação fim a fim do header `traceparent` da Ingestion API → coluna `outbox` → header Kafka → Delivery Worker → requisição HTTP de saída e `delivery_attempts.trace_id`. |
| **Fronteiras Garantidas por Tooling** | `dependency-cruiser` e ESLint impedem que `modules/domain` importe I/O/npm e proíbem `fetch`/`undici`/`http` fora de `modules/security-egress`. |
| **Qualidade com Infra Real** | **68 testes unitários + property-based (`fast-check`)** e **33 testes de integração reais** com **Testcontainers** (PostgreSQL 16 + Apache Kafka 3.9.0 KRaft + receptor HTTP local). |

---

## Arquitetura

### Fluxo ponta a ponta

```mermaid
flowchart LR
  Client["Aplicação Produtora"] -->|"POST /events\n(X-API-Key, Idempotency-Key, traceparent)"| API["apps/ingestion-api\nFastify :3000"]

  API -->|"Transação única:\nevents + deliveries + outbox"| PG[("PostgreSQL 16")]

  PG -->|"Poll com\nFOR UPDATE SKIP LOCKED"| Relay["apps/outbox-relay\nWorker :3001"]
  Relay -->|"sendBatch (acks=-1)\n+ header traceparent"| Kafka[["Apache Kafka\nwebhooks.fresh"]]

  Kafka -->|"Consumer manual commit\n(at-least-once)"| Worker["apps/delivery-worker\nWorker :3002"]
  Worker -->|"1. Claim ENQUEUED -> DELIVERING\n3. Grava resultado + attempt"| PG
  Worker -->|"2. POST assinado (HMAC + SSRF guard\n+ DNS pinning + cap de bytes)"| Target["Endpoint do Tenant"]
```

### Máquina de estados de uma entrega

```mermaid
stateDiagram-v2
  [*] --> PENDING: POST /events (commit atômico)
  PENDING --> ENQUEUED: Outbox Relay publica no Kafka
  ENQUEUED --> DELIVERING: Delivery Worker faz claim (FOR UPDATE)
  DELIVERING --> SUCCEEDED: HTTP 2xx
  DELIVERING --> RETRY_SCHEDULED: 408 / 429 / 5xx / timeout / rede\n(attempt_count < max_attempts)
  DELIVERING --> DLQ: SSRF_BLOCKED / 3xx / 4xx permanente /\nendpoint inativo / max_attempts esgotado
  RETRY_SCHEDULED --> ENQUEUED: Reagendamento (Etapa 5)
  DLQ --> ENQUEUED: Replay explícito auditado (Etapa 5)
  SUCCEEDED --> [*]
```

---

## Estrutura do Repositório

O projeto usa **pnpm workspaces** em ESM (`"type": "module"`) com TypeScript Project References (`tsc -b`) e direção estrita de dependências: `apps/* → modules/* → modules/domain`.

```text
hookgrid/
├── apps/
│   ├── ingestion-api/        # API HTTP Fastify (:3000): tenants, endpoints, rotação de segredo, ingestão e consultas
│   ├── outbox-relay/         # Processo leve (:3001): polling SKIP LOCKED -> Kafka com backoff exponencial
│   └── delivery-worker/      # Processo leve (:3002): consumo Kafka -> claim DB -> envio HTTP seguro -> auditoria
├── modules/
│   ├── domain/               # Núcleo 100% puro (zero npm / zero node:*): máquina de estados, JSON canônico, backoff, assinatura
│   ├── contracts/            # Schemas Zod, W3C traceparent, headers X-HookGrid-* e erros RFC 9457 (Problem Details)
│   ├── security-egress/      # Único ponto de I/O HTTP: AES-256-GCM, HMAC-SHA256, classificador IP, SSRF guard e undici DNS pinning
│   ├── persistence/          # PostgreSQL (pg parametrizado), repositórios transacionais e migrations SQL (V001..V003)
│   └── messaging/            # Adapters Kafka (producer idempotente + consumer com commit manual de offset)
├── contracts/
│   ├── openapi.yaml          # Especificação OpenAPI 3.1 da Ingestion API
│   └── asyncapi.yaml         # Contrato AsyncAPI 3.0 das mensagens Kafka
├── docs/
│   └── adr/                  # Architecture Decision Records (ADR-0001, ADR-0002, ADR-0003)
├── infra/
│   └── compose/              # Docker Compose local (PostgreSQL 16, Redis 7, Apache Kafka 3.9 KRaft + init de tópicos)
└── tests/
    └── integration/          # Suites reais com Testcontainers (ingestion-api, outbox-relay, delivery-worker)
```

---

## Decisões Arquiteturais (ADRs) e Contratos

- [ADR-0001 — Ingestion API, Idempotência e Outbox Transacional](docs/adr/0001-ingestion-idempotency-outbox.md)
- [ADR-0002 — Outbox Relay via `FOR UPDATE SKIP LOCKED` e Publicação Kafka](docs/adr/0002-outbox-relay-skip-locked-kafka.md)
- [ADR-0003 — Segurança Outbound (HMAC + Anti-SSRF/DNS Pinning) e Delivery Worker](docs/adr/0003-outbound-security-hmac-ssrf-worker.md)
- [Contrato HTTP (OpenAPI 3.1)](contracts/openapi.yaml)
- [Contrato de Mensageria (AsyncAPI 3.0)](contracts/asyncapi.yaml)

---

## Rotas HTTP e Protocolo de Entrega

### Ingestion API (`http://localhost:3000`)

| Método e Rota | Autenticação | Descrição |
| :--- | :--- | :--- |
| `GET /healthz` | Pública | Liveness probe |
| `GET /readyz` | Pública | Readiness probe (valida PostgreSQL) |
| `POST /admin/tenants` | `X-Admin-Key` | Cria tenant e retorna `apiKey` em texto puro uma única vez (salva apenas SHA-256) |
| `POST /endpoints` | `X-API-Key` | Registra destino e retorna `signingSecret` (`whsec_*`) uma única vez (salva AES-256-GCM) |
| `GET /endpoints` | `X-API-Key` | Lista endpoints do tenant com paginação por cursor (`limit`, `cursor`) |
| `GET /endpoints/:endpointId` | `X-API-Key` | Detalhes públicos de um endpoint (sem segredos) |
| `PATCH /endpoints/:endpointId` | `X-API-Key` | Atualização parcial (`url`, `eventTypes`, `status`, limites, `maxAttempts`) |
| `POST /endpoints/:endpointId/rotate-secret` | `X-API-Key` | Rotaciona o segredo HMAC mantendo o anterior ativo por `gracePeriodSeconds` |
| `POST /events` | `X-API-Key` | Ingestão transacional (`202 Accepted`), suporta `Idempotency-Key` e `traceparent` |
| `GET /events/:eventId` | `X-API-Key` | Metadados do evento e contagem consolidada de entregas por status (`deliverySummary`) |

> Todos os erros seguem **RFC 9457 (`application/problem+json`)** com `code`, `detail`, `instance` e `traceId`.

### Health Probes dos Workers
- **Outbox Relay (`:3001`):** `GET /healthz` (snapshot do loop) e `GET /readyz` (PostgreSQL + Kafka producer).
- **Delivery Worker (`:3002`):** `GET /healthz` (estado do processo) e `GET /readyz` (PostgreSQL + Kafka consumer).

### Verificação de Assinatura HMAC no Receptor

Cada webhook entregue inclui os headers:
- `X-HookGrid-Event-Id` — UUID do evento
- `X-HookGrid-Delivery-Id` — UUID da entrega
- `X-HookGrid-Timestamp` — timestamp Unix em segundos
- `X-HookGrid-Signature` — `v1=<hmac_hex>` (ou `v1=<novo_hex>,v1=<anterior_hex>` durante a janela de rotação)
- `traceparent` — contexto W3C propagado

Exemplo de validação no consumidor (Node.js):

```js
import { createHmac, timingSafeEqual } from "node:crypto";

export function verifyHookGridWebhook({ rawBody, timestamp, signatureHeader, secret, toleranceSec = 300 }) {
  const ts = Number(timestamp);
  if (!Number.isInteger(ts) || Math.abs(Math.floor(Date.now() / 1000) - ts) > toleranceSec) {
    return false;
  }

  const expected = createHmac("sha256", secret)
    .update(`${ts}.${rawBody}`, "utf8")
    .digest();

  return signatureHeader.split(",").some((part) => {
    const trimmed = part.trim();
    if (!trimmed.startsWith("v1=")) return false;
    const candidate = Buffer.from(trimmed.slice(3), "hex");
    return candidate.length === expected.length && timingSafeEqual(expected, candidate);
  });
}
```

---

## Como Rodar Localmente

### Pré-requisitos
- **Node.js `>= 22`**
- **pnpm**
- **Docker** e **Docker Compose**

### 1. Instalar dependências e subir infraestrutura

```bash
pnpm install
cp .env.example .env
make up
make migrate
```

Isso sobe **PostgreSQL 16**, **Redis 7**, **Apache Kafka 3.9.0 (KRaft)**, cria os tópicos (`webhooks.fresh`, `webhooks.retry`, `webhooks.dlq`) e aplica as migrations `V001`–`V003`.

### 2. Subir os 3 processos + um receptor HTTP local

Em terminais separados:

```bash
# Terminal 1: Ingestion API (:3000)
make dev-api

# Terminal 2: Outbox Relay (:3001)
make dev-relay

# Terminal 3: Delivery Worker (:3002)
# Por segurança, loopback/HTTP são bloqueados por padrão (e proibidos com NODE_ENV=production).
# Para testar contra um receptor em 127.0.0.1:9999 localmente:
ALLOW_HTTP_DESTINATIONS=true UNSAFE_ALLOW_PRIVATE_IPS=true ALLOWED_PORTS=9999 make dev-worker
```

Em um 4º terminal, suba um receptor HTTP simples na porta `9999` para inspecionar os webhooks recebidos:

```bash
node -e '
const http = require("node:http");
http.createServer((req, res) => {
  const chunks = [];
  req.on("data", c => chunks.push(c));
  req.on("end", () => {
    console.log("Webhook recebido:", {
      url: req.url,
      eventId: req.headers["x-hookgrid-event-id"],
      deliveryId: req.headers["x-hookgrid-delivery-id"],
      timestamp: req.headers["x-hookgrid-timestamp"],
      signature: req.headers["x-hookgrid-signature"],
      traceparent: req.headers["traceparent"],
      body: Buffer.concat(chunks).toString("utf8"),
    });
    res.writeHead(200, { "Content-Type": "application/json" });
    res.end(JSON.stringify({ ok: true }));
  });
}).listen(9999, "127.0.0.1", () => console.log("Receptor ouvindo em http://127.0.0.1:9999"));
'
```

### 3. Executar o fluxo completo via `curl`

```bash
ADMIN_KEY="change-me-dev-admin-key-at-least-16-chars"

# 1. Criar tenant e capturar a API key
TENANT_KEY=$(curl -s -X POST http://localhost:3000/admin/tenants \
  -H "Content-Type: application/json" \
  -H "X-Admin-Key: $ADMIN_KEY" \
  -d '{"name":"acme"}' | node -pe 'JSON.parse(fs.readFileSync(0,"utf8")).apiKey')

# 2. Cadastrar endpoint inscrito em "order.created"
EP_ID=$(curl -s -X POST http://localhost:3000/endpoints \
  -H "Content-Type: application/json" \
  -H "X-API-Key: $TENANT_KEY" \
  -d '{"url":"http://127.0.0.1:9999/webhooks","eventTypes":["order.created"]}' \
  | node -pe 'JSON.parse(fs.readFileSync(0,"utf8")).id')

# 3. (Opcional) Rotacionar segredo HMAC — o worker passará a enviar duas assinaturas v1= na janela
curl -s -X POST "http://localhost:3000/endpoints/$EP_ID/rotate-secret" \
  -H "Content-Type: application/json" \
  -H "X-API-Key: $TENANT_KEY" \
  -d '{"gracePeriodSeconds":3600}'

# 4. Ingerir evento com Idempotency-Key e W3C traceparent
EVENT_ID=$(curl -s -X POST http://localhost:3000/events \
  -H "Content-Type: application/json" \
  -H "X-API-Key: $TENANT_KEY" \
  -H "Idempotency-Key: order-created-001" \
  -H "traceparent: 00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01" \
  -d '{"eventType":"order.created","payload":{"orderId":"ord_1001","amountCents":9900}}' \
  | node -pe 'JSON.parse(fs.readFileSync(0,"utf8")).eventId')

# 5. Consultar resumo de entregas (deve evoluir de PENDING -> ENQUEUED -> SUCCEEDED)
curl -s "http://localhost:3000/events/$EVENT_ID" -H "X-API-Key: $TENANT_KEY"
```

### 4. Inspecionar auditoria no banco (`make psql-ro`)

```sql
SELECT id, status, attempt_count, last_http_status, last_error_code, delivered_at
FROM deliveries
ORDER BY created_at DESC LIMIT 5;

SELECT delivery_id, attempt_number, response_status, latency_ms, outcome, trace_id
FROM delivery_attempts
ORDER BY created_at DESC LIMIT 5;
```

> **Dica:** para ver o bloqueio anti-SSRF em ação, suba o worker apenas com `make dev-worker` (sem as flags locais) e dispare outro evento para `http://127.0.0.1:9999/webhooks` — a entrega irá direto para `DLQ` com `outcome = 'SSRF_BLOCKED'` em `0ms` sem abrir conexão.

---

## Testes e Gates de Qualidade

| Comando | O que valida |
| :--- | :--- |
| `make verify-fast` | `tsc -b` + `tsc -p tsconfig.test.json` + `eslint` + `dependency-cruiser` + testes unitários e `fast-check` |
| `make verify` | Tudo acima + testes de integração reais com **Testcontainers** (PostgreSQL 16 + Kafka 3.9.0 + mock HTTP) |
| `make ps` / `make logs` | Status e logs da infraestrutura Docker |
| `make kafka-topics` | Lista tópicos provisionados no Kafka |
| `make psql-ro` | Abre `psql` com usuário somente leitura (`hookgrid_ro`) |

### Cobertura dos testes automatizados
- **Unitários & Property-Based (`fast-check`) — 12 suites / 68 testes:** transições válidas da máquina de estados, canonicalização JSON determinística, backoff exponencial + full jitter, formatação/parse/tolerância/rotação de assinatura HMAC, criptografia AES-256-GCM, classificação de faixas IPv4/IPv6 e guarda anti-SSRF/DNS rebinding.
- **Integração Real (Testcontainers) — 3 suites / 33 testes:**
  - `ingestion-api.test.ts`: atomicidade e rollback de transação, corrida concorrente de 10 requests com mesma `Idempotency-Key`, isolamento cross-tenant, RFC 9457, `EXPLAIN` provando uso de índice GIN.
  - `outbox-relay.test.ts`: concorrência multi-réplica (`FOR UPDATE SKIP LOCKED`), indisponibilidade/recuperação de broker, crash entre publish e commit (*at-least-once* sem regressão de estado), isolamento de poison messages, `EXPLAIN` do índice parcial e shutdown gracioso.
  - `delivery-worker.test.ts`: fluxo ponta a ponta via Kafka, rotação HMAC durante e após a janela de graça, bloqueio SSRF, proteção contra DNS rebinding (TOCTOU) e respostas DNS mistas, recusa de redirect `302`, consumo idempotente, retry vs esgotamento para DLQ, truncamento seguro de resposta de 256 KiB, recusa de boot inseguro em produção e shutdown gracioso.

---

## Roadmap

- [x] **Etapa 1 — Fundação & Infraestrutura:** Monorepo TypeScript estrito, `dependency-cruiser`, ESLint, Docker Compose (PostgreSQL 16, Redis 7, Kafka 3.9 KRaft) e migrations SQL (`V001`–`V003`).
- [x] **Etapa 2 — Ingestion API & Outbox Transacional:** CRUD de tenants/endpoints, AES-256-GCM, idempotência concorrente, fan-out transacional, OpenAPI 3.1 e RFC 9457.
- [x] **Etapa 3 — Outbox Relay:** Polling concorrente com `FOR UPDATE SKIP LOCKED`, publicação em lote no Kafka com propagação de `traceparent` e backoff.
- [x] **Etapa 4 — Segurança Outbound & Delivery Worker:** `@hookgrid/security-egress` (HMAC + rotação, anti-SSRF + DNS pinning, proteção anti-OOM), consumer Kafka manual-commit e `apps/delivery-worker`.
- [ ] **Etapa 5 — Resiliência Avançada:** Rate limiter distribuído (Token Bucket atômico em Lua/Redis), Circuit Breaker por endpoint, bulkheads de concorrência, agendador de retries (`webhooks.retry`), parsing de `Retry-After` e API auditada de replay de DLQ.
- [ ] **Etapa 6 — Observabilidade:** OpenTelemetry traces/métricas distribuídas, dashboards Grafana e alertas de lag/DLQ.
- [ ] **Etapa 7 — Chaos & Load Testing:** Falhas de rede/latência com Toxiproxy (`tests/chaos`) e benchmarks de vazão/p99 com k6 (`tests/load`).
