# ADR-0002: Outbox Relay via `FOR UPDATE SKIP LOCKED` e Publicação Kafka

- **Status:** Aceito
- **Data:** 2026-12-18
- **Escopo:** `docs/adr`, `contracts`, `modules/domain`, `modules/contracts`, `modules/persistence`, `modules/messaging`, `apps/outbox-relay`

## Contexto
Após a Ingestion API (`apps/ingestion-api`) persistir atomicamente `events`, `deliveries` e `outbox` em PostgreSQL (ADR-0001), precisamos de um processo dedicado (`apps/outbox-relay`) capaz de ler registros `PENDING` da tabela `outbox`, publicá-los nos tópicos Kafka correspondentes com propagação do cabeçalho W3C `traceparent` e atualizar o estado em banco sem duplicar reivindicações entre réplicas concorrentes nem perder eventos quando o broker estiver indisponível.

## Forças e Restrições
- **Semântica at-least-once sem perda:** falhas temporárias no Kafka não podem descartar registros nem travar indefinidamente o processamento de outras linhas válidas.
- **Escalabilidade horizontal segura:** múltiplas réplicas do relay devem operar em paralelo sobre a mesma tabela `outbox` sem disputar os mesmos registros.
- **Compatibilidade com schema existente:** reutilizar `V001`–`V003` (especialmente o índice parcial `idx_outbox_pending_poll` e os `CHECK` constraints de `outbox.status` e `deliveries.status`) sem exigir nova migration nesta etapa.
- **Limitação de conexões e proteção do event loop Node.js:** evitar esgotar o pool do PostgreSQL, evitar *hot-loop* sob indisponibilidade do broker e garantir shutdown gracioso sem cortes abruptos em meio a um lote.

## Decisão
1. **Polling concorrente com `FOR UPDATE SKIP LOCKED` em transação curta:**
   - Cada ciclo do relay abre uma transação via `withTransaction` e configura explicitamente timeouts no escopo local da transação com SQL parametrizado:
     `SELECT set_config('statement_timeout', $1, true), set_config('idle_in_transaction_session_timeout', $2, true)`.
   - Reivindica até `OUTBOX_BATCH_SIZE` registros (padrão `50`, máximo `500`) com:
     `SELECT ... FROM outbox WHERE status = 'PENDING' AND next_attempt_at <= now() ORDER BY next_attempt_at, created_at LIMIT $1 FOR UPDATE SKIP LOCKED`, aproveitando o índice parcial `idx_outbox_pending_poll`.
2. **Publicação em lote limitada enquanto a transação permanece aberta:**
   - O lote reivindicado é enviado via `KafkaOutboxPublisher` (`kafkajs`) usando `sendBatch`, `idempotent: true`, `maxInFlightRequests: 1`, `acks: -1` e retries internos curtos (`retries: 1`, `initialRetryTime: 200`, `maxRetryTime: 500`) com `KAFKA_REQUEST_TIMEOUT_MS` (padrão `5000ms`).
   - A configuração valida no boot que `KAFKA_REQUEST_TIMEOUT_MS < DB_IDLE_TX_TIMEOUT_MS` (padrão `5000ms < 15000ms`), impedindo que o broker trave a conexão de banco além do orçamento da transação.
3. **Transições atômicas de estado no commit:**
   - Sucessos marcam `outbox.status = 'ENQUEUED'` (`published_at = now()`, `last_error = NULL`) e avançam `deliveries.status = 'ENQUEUED'` apenas quando o status atual está em `('PENDING', 'RETRY_SCHEDULED')`, evitando qualquer regressão de `DELIVERING`, `SUCCEEDED` ou `DLQ`.
   - Falhas transitórias incrementam `attempt_count`, agendam `next_attempt_at` com backoff exponencial + *full jitter* (`computeBackoffMs` em `modules/domain`) e marcam `status = 'FAILED'` apenas ao atingir `OUTBOX_MAX_ATTEMPTS`.
   - Falhas permanentes (ex.: tópico inválido, payload não serializável ou erro não recuperável do broker) marcam apenas os registros afetados como `FAILED` sem impedir a publicação das demais linhas válidas do lote.

## Alternativas Rejeitadas
- **CDC com Debezium na v1:** descartado pelo custo operacional e complexidade de infraestrutura (Kafka Connect, slots de replicação lógica, monitoramento de WAL bloat e schema drift) antes que o polling SQL seja um gargalo medido.
- **Claim-and-release com `locked_until` e status `PROCESSING`:** descartado neste momento porque exigiria uma nova migration (`V004`) alterando o `CHECK` constraint de `outbox.status`, adicionando colunas de lease e um loop *reaper* adicional para recuperar leases expirados.

## Consequências e Invariantes
- **Ganhos:**
  - Implementação simples, previsível e 100% aderente ao schema `V002`/`V003` e ao índice `idx_outbox_pending_poll`.
  - Concorrência multi-réplica livre de duplicidade de reivindicação via `FOR UPDATE SKIP LOCKED`.
  - Isolamento de mensagens envenenadas dentro do lote e propagação íntegra de W3C `traceparent` (omitindo valores malformados com log `warn`).
- **Custos/Riscos aceitos:**
  - **Conexão DB retida durante I/O ao broker:** mitigado com pool pequeno por réplica (`DB_POOL_MAX = 4`), lote limitado (`50`), `acks: -1` com timeout curto e `idle_in_transaction_session_timeout`.
  - **Janela de crash entre ACK do Kafka e `COMMIT` no PostgreSQL:** caso o processo caia ou o `COMMIT` falhe após o Kafka aceitar o lote, o PostgreSQL faz `ROLLBACK`, mantendo as linhas `PENDING` e gerando republicação (*at-least-once*). Os consumidores downstream mitigam duplicidades usando `event_id` e `delivery_id` estáveis e transições idempotentes de estado.
- **Impacto no runtime Node:**
  - Um único loop sequencial de polling por processo (sem `Promise.all` ilimitado sobre lotes ou I/O).
  - Em falhas transitórias de broker, o loop aplica backoff exponencial com *full jitter* (`computeBackoffMs`), evitando tempestades de reconexão e saturação de CPU/PostgreSQL.
  - Em `SIGTERM`/`SIGINT`, o relay sinaliza parada, aborta a espera do ciclo atual via `AbortController`, drena o tick em voo e só então fecha servidor Fastify (`/healthz`, `/readyz`), desconecta o producer Kafka e encerra o pool PostgreSQL dentro de `OUTBOX_SHUTDOWN_TIMEOUT_MS`.
- **Invariante verificável:**
  - Propriedades `fast-check` em `modules/domain/test/backoff.test.ts` cobrindo limites, finitude, monotonicidade (`jitter: "none"`) e extremos de `randomSample` (`0` e `1`).
  - Testes unitários em `modules/messaging/test/message-builder.test.ts` validando `traceparent`, `outbox_id`, `message_key` e classificação de erros permanentes.
  - Testes de integração reais em `tests/integration/outbox-relay.test.ts` com Testcontainers (PostgreSQL 16 + Kafka 3.9.0 KRaft) validando fluxo feliz, concorrência multi-réplica (`SKIP LOCKED`), indisponibilidade/recuperação do broker, crash entre publish e commit (*at-least-once* sem regressão de `deliveries.status`), esgotamento de tentativas, isolamento de erro permanente, `EXPLAIN` confirmando `idx_outbox_pending_poll` e shutdown gracioso.

## Gatilhos de Revisão
- Migrar para padrão **claim-lease (`V004`)** ou **CDC (Debezium)** caso a latência média de `publishBatch` passe a segurar conexões por tempo excessivo, gerando contenção de pool, aumento de `idle in transaction` ou lag crescente no PostgreSQL sob carga sustentada.

## Evidência Esperada
- `make verify` verde cobrindo `build`, `typecheck:tests`, `lint`, `depcruise`, `test:unit` (incluindo `fast-check`) e `test:integration` (`ingestion-api` + `outbox-relay` contra PostgreSQL e Kafka reais via Testcontainers).
