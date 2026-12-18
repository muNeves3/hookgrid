# AGENTS.md — HookGrid Engineering Harness (Node.js + TypeScript)

Motor distribuído multi-tenant de entrega de webhooks (monólito modular com deploy separado).
Idioma de código, commits, logs e contratos: **Inglês**. Documentação em `docs/`: **Português ou Inglês** (seguir o arquivo existente).

## 1. Stack e Topologia (`pnpm` workspaces + ESM)

- Runtime: **Node.js LTS** com **TypeScript** (`"type": "module"`, sem misturar `require()` e `import`).
- HTTP (`apps/ingestion-api`): **Fastify** *(troque por NestJS + FastifyAdapter se adotar a opção híbrida)*.
- Workers (`apps/outbox-relay`, `apps/delivery-worker`): **TypeScript puro** (processos leves sem servidor HTTP desnecessário, exceto `/healthz` e `/metrics`).
- Validação em runtime: **`zod`** (ou **`TypeBox`**). Logs: **`pino`** (JSON estruturado).
- Testes: **`Vitest`**, **`fast-check`**, **Testcontainers for Node**, **Toxiproxy**, **k6**.

Módulos internos:
- `apps/ingestion-api` — API HTTP (validação, `Idempotency-Key`, gravação `events` + `outbox`).
- `apps/outbox-relay` — Polling `FOR UPDATE SKIP LOCKED` → publicação no broker com `traceparent`.
- `apps/delivery-worker` — Consumo, Token Bucket Redis, Circuit Breaker, HMAC, SSRF guard, Retry/DLQ.
- `modules/domain` — **Núcleo puro.** Proibido importar Fastify, NestJS, `pg`, ORMs, `ioredis`, clientes Kafka/SQS, `undici` ou módulos de I/O de rede/disco.
- `modules/contracts` — Schemas de envelopes, headers W3C e erros RFC 9457.
- `modules/persistence` — PostgreSQL (`pg` com queries SQL parametrizadas) e migrations SQL explícitas (`db/migrations`).
- `modules/messaging` — Adapters Kafka/SQS (`webhooks.fresh`, `webhooks.retry`, `webhooks.dlq`).
- `modules/rate-limiter` — Token Bucket atômico em Redis (`lua/token_bucket.lua`).
- `modules/security-egress` — Assinatura HMAC e cliente HTTP (`undici`) com defesa anti-SSRF.

Direção permitida: `apps/*` → `modules/*` → `modules/domain` (nunca o inverso; `apps/*` não se importam entre si).
Essas fronteiras são validadas por **`dependency-cruiser`** em `make verify`.

## 2. Comandos do Harness (Use sempre os targets do Makefile)

| Comando | Uso | Quando rodar |
| :--- | :--- | :--- |
| `make up` | Sobe Postgres, Kafka, Redis e stack OTel local | Início da sessão / debug |
| `make verify-fast` | `tsc --noEmit` + lint + `depcruise` + `vitest` (unit + `fast-check`) | Feedback rápido após cada edição |
| `make verify` | Tudo acima + `tests/integration` (Testcontainers) | **Gate obrigatório** antes de concluir |
| `make test-chaos` | Suite Toxiproxy (`tests/chaos`) | Ao alterar relay, worker, retry, CB ou Redis |
| `make test-load` | Scripts k6 (`tests/load`) | Ao alterar concorrência, pool, Lua ou bulkheads |

Regras de evidência:
- Não declare uma tarefa como concluída sem colar o resultado real do comando de verificação exigido.
- Se possuir acesso a MCP read-only (`docs/harness/mcp.json.example`), use-o para inspecionar schema/índices PostgreSQL e consultar docs atualizadas em vez de especular.
- É proibido editar contratos (`contracts/`), regras do `dependency-cruiser`, desabilitar rules de ESLint ou usar `@ts-ignore` / `@ts-expect-error` para forçar build verde.

## 3. Máquina de Estados e Invariantes Obrigatórios

Fluxo de vida de um evento:
`PENDING → ENQUEUED → DELIVERING → SUCCEEDED | RETRY_SCHEDULED | DLQ`

Transições válidas de retry/DLQ:
- `RETRY_SCHEDULED → ENQUEUED → DELIVERING` (enquanto `attempt_count < max_attempts`).
- `DLQ → ENQUEUED` exclusivamente via API de replay explícito (auditoria obrigatória).

Invariantes:
1. **Zero dual-write:** `POST /events` só retorna `HTTP 202` após commit atômico de `events` + `outbox`.
2. **Idempotência:** Mesma `(tenant_id, idempotency_key)` retorna o resultado lógico já aceito sem criar segundo registro em `outbox`.
3. **Outbox seguro para concorrência:** Relay usa `FOR UPDATE SKIP LOCKED` com lote limitado e índice parcial em `status = 'PENDING'`.
4. **Propagação de trace:** Propagar W3C `traceparent` da Ingestion API → coluna no `outbox` → header do broker → Delivery Worker → span outbound.
5. **Segurança outbound (SSRF):** Proibido chamar `fetch`/HTTP direto fora de `modules/security-egress`. Resolver DNS uma vez, bloquear faixas privadas, loopback, link-local, metadata (`169.254.169.254`) e IPv6-mapeado, fixar o IP resolvido no socket/`dispatcher` e usar `redirect: 'manual'`.
6. **Segredos e logs:** Logs em JSON (`pino`) com `trace_id`, `span_id`, `tenant_id`, `event_id` e `attempt_number`. Redact obrigatório em segredos HMAC, headers de auth e payloads sensíveis.
7. **Erros HTTP:** Respostas de erro no formato **RFC 9457 (`application/problem+json`)**.
8. **Event loop e backpressure:** Nunca usar `Promise.all` sem limite de concorrência sobre lotes externos/DB, evitar APIs síncronas (`*Sync`) e regexes vulneráveis a ReDoS no hot path.
9. **Shutdown gracioso:** Tratar `SIGTERM`/`SIGINT` parando o consumo, drenando entregas em voo dentro do *grace period* e fechando pools de banco/Redis/broker antes de sair.

## 4. Padrões de TypeScript e Testes

- **TypeScript estrito:** `strict: true` e `noUncheckedIndexedAccess: true`. Proibido `any` e assertions cegas (`as Foo`) sobre dados externos; valide sempre com schema (`zod`/`TypeBox`) na borda.
- **SQL parametrizado:** Sem interpolação de strings em queries e sem `SELECT *`.
- **Sem `setTimeout` arbitrário em testes:** use `vi.useFakeTimers()`, relógio injetável (`Clock`) ou polling determinístico com timeout curto.
- **Sem SQLite/mocks em testes de integração:** use Testcontainers reais para Postgres, Kafka e Redis.
- **Property-based testing (`fast-check`):** obrigatório para regras em `modules/domain` (transições de estado, backoff + full jitter, assinatura/verificação HMAC).
- **Migrations:** nunca edite migration já aplicada; crie nova migration SQL versionada alinhada aos índices das queries reais.
- **Escopo mínimo:** não refatore fora da fatia atribuída nem adicione dependências npm sem justificativa em ADR ou aprovação explícita.

## 5. Protocolo Multiagentes (Worktrees e Papéis)

Cada tarefa roda em um **Git worktree isolado** com contexto limpo. Leia o prompt correspondente em `docs/harness/roles/` antes de iniciar.

| Papel | Permissão de Escrita | Saída Esperada |
| :--- | :--- | :--- |
| `architect` | `docs/adr/`, `contracts/`, `db/migrations/` | ADR curto, contrato OpenAPI/AsyncAPI e critérios de aceite |
| `implementer` | Somente os módulos da fatia designada | Código + unit/`fast-check` + `make verify` verde |
| `chaos-tester` | `tests/integration/`, `tests/chaos/`, `tests/load/` | Testes adversariais escritos sem histórico do implementador |
| `reviewer` | **Read-only** (nunca edita código) | Relatório de riscos no `git diff` (concorrência, event loop, SSRF, SQL, tipos fracos) |

Escalonar para revisão humana antes de prosseguir se:
- Houver conflito entre spec/ADR e comportamento atual;
- A mudança alterar schema de banco destrutivamente, política de SSRF ou formato de assinatura HMAC;
- Um teste de harness falhar após **3 tentativas** de correção (pare e apresente diagnóstico + logs).

## 6. Definition of Done

- [ ] Escopo restrito aos arquivos permitidos pela fatia.
- [ ] `make verify` verde (e `make test-chaos` se mexeu em concorrência, rede, event loop ou retry).
- [ ] Nenhum invariante da seção 3 violado ou regra de lint/`depcruise` silenciada.
- [ ] Revisão `reviewer` (read-only) executada no `git diff` contra `main`.
- [ ] Falhas sutis barradas pelo harness registradas em `docs/harness/caught-bugs.md`.