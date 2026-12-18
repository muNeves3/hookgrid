# ADR-0001: Ingestion API, Idempotência e Outbox Transacional

- **Status:** Aceito
- **Data:** 2026-12-18
- **Escopo:** `docs/adr`, `contracts`, `modules/domain`, `modules/contracts`, `modules/persistence`, `apps/ingestion-api`

## Contexto
A Ingestion API (`apps/ingestion-api`) é o ponto de entrada multi-tenant do HookGrid para cadastro de tenants/endpoints e recebimento de eventos (`POST /events`). Ela precisa garantir aceitação confiável com resposta `HTTP 202` sem perda de eventos, sem duplicidade sob retentativas concorrentes do cliente e sem vazamento de credenciais ou isolamento fraco entre tenants.

## Forças e Restrições
- **Zero dual-write:** um evento aceito com `202` precisa existir atomicamente em `events`, `deliveries` e `outbox`, evitando publicar no broker antes do commit ou perder mensagens após crash entre banco e broker.
- **Concorrência sob retry de clientes:** múltiplos requests simultâneos com a mesma `(tenant_id, idempotency_key)` não podem gerar entregas duplicadas nem race conditions de leitura/escrita.
- **Performance de matching de endpoints:** a busca de endpoints inscritos em um `event_type` ocorre no hot path da ingestão e deve usar o índice GIN existente (`idx_endpoints_event_types_gin`).
- **Segurança de segredos em repouso:** `api_key` e `signing_secret` não podem ficar em texto puro no PostgreSQL nem vazar em logs ou payloads do `outbox`.
- **Proteção do event loop Node.js:** evitar travamentos por payloads gigantes, objetos profundamente aninhados ou fan-out descontrolado de queries concorrentes.

## Decisão
1. **Escrita atômica em transação única PostgreSQL (`events` + `deliveries` + `outbox`):**
   - `POST /events` executa dentro de `withTransaction` (`BEGIN` / `COMMIT` / `ROLLBACK`), inserindo o evento, criando 1 registro em `deliveries` (`PENDING`) por endpoint ativo inscrito e 1 registro em `outbox` (`PENDING`, `topic = 'webhooks.fresh'`, referenciando `delivery_id`) antes de responder `HTTP 202`.
2. **Idempotência concorrente via índice parcial + `ON CONFLICT DO NOTHING`:**
   - Reaproveita o índice único parcial `uq_events_tenant_idempotency` (`(tenant_id, idempotency_key) WHERE idempotency_key IS NOT NULL`) com `INSERT ... ON CONFLICT (tenant_id, idempotency_key) WHERE idempotency_key IS NOT NULL DO NOTHING RETURNING ...`.
   - Em caso de conflito (`rowCount === 0`), lê o registro já commitado e compara `event_type` e `payload_hash` (SHA-256 do JSON canonicalizado deterministicamente em `modules/domain`): se iguais, retorna replay lógico (`202` + `Idempotency-Replayed: true`); se divergentes, retorna `409 Conflict` (`IDEMPOTENCY_CONFLICT`, RFC 9457).
3. **Matching de endpoints via operador de contenção GIN:**
   - Consulta endpoints ativos com `WHERE tenant_id = $1 AND status = 'ACTIVE' AND event_types @> ARRAY[$2]::text[]`, aproveitando `idx_endpoints_event_types_gin` (`USING GIN (event_types)`).
4. **Proteção de segredos com `node:crypto`:**
   - `api_key` (`hg_live_<32B base64url>`) é exibida apenas na criação do tenant e armazenada exclusivamente como digest SHA-256 (`api_key_hash`). Comparação de `ADMIN_API_KEY` usa `timingSafeEqual` sobre digests SHA-256 de tamanho fixo.
   - `signing_secret` (`whsec_<32B base64url>`) é exibido apenas na criação do endpoint e cifrado em repouso com AES-256-GCM usando IV aleatório de 12 bytes no formato `v1:<iv_b64>:<tag_b64>:<ct_b64>`.
5. **Contratos de borda e erros padronizados:**
   - Schemas Zod e parsing W3C `traceparent` centralizados em `@hookgrid/contracts`, com erros HTTP no formato RFC 9457 (`application/problem+json`).

## Alternativas Rejeitadas
- **Dual-write direto para Kafka na Ingestion API:** rejeitado por impossibilitar atomicidade entre commit no PostgreSQL e publicação no broker, abrindo janela de eventos fantasmas ou perdidos em caso de falha de rede ou crash.
- **`SELECT` antes de `INSERT` sem `ON CONFLICT` para idempotência:** rejeitado por sofrer race condition (TOCTOU) sob requisições simultâneas com a mesma `Idempotency-Key`, causando erros `23505` não tratados ou duplicação de efeito colateral.
- **Filtro com `$2 = ANY(event_types)`:** rejeitado porque o operador `ANY` em arrays de texto não utiliza o índice GIN (`idx_endpoints_event_types_gin`), degradando para scan sequencial conforme o volume de endpoints cresce.
- **Armazenar `api_key` ou `signing_secret` em texto puro:** rejeitado por ampliar o blast radius em caso de vazamento de banco, backup ou logs de leitura.

## Consequências e Invariantes
- **Ganhos:**
  - Atomicidade real de ingestão (zero dual-write) e idempotência segura sob rajadas concorrentes.
  - Consulta de endpoints aderente ao índice GIN já criado na Etapa 1.
  - Contratos explícitos (OpenAPI 3.1, AsyncAPI 3.0 e schemas Zod) compartilháveis entre serviços.
- **Custos/Riscos aceitos:**
  - Canonicalização JSON e SHA-256 rodam na thread principal do Node.js por evento ingerido (mitigados por limites rígidos de tamanho e profundidade).
  - Criptografia simétrica com chave única de ambiente (`SECRET_ENCRYPTION_KEY`) inicialmente sem rotação automática multi-versão (o prefixo `v1:` prepara rotação futura).
- **Impacto no runtime Node:**
  - Limite explícito de body no Fastify (`BODY_LIMIT_BYTES`, padrão `262144` bytes / 256 KiB).
  - Guarda de profundidade máxima (`maxDepth = 32`) na canonicalização JSON em `modules/domain`, prevenindo stack overflow e bloqueio prolongado do event loop.
  - Inserção em lote de `deliveries` e `outbox` via `UNNEST(...)` em uma única query por tabela, reduzindo roundtrips ao PostgreSQL sem recorrer a `Promise.all` ilimitado.
- **Invariante verificável:**
  - Propriedades `fast-check` para canonicalização JSON determinística e rejeição de profundidade excessiva / números não finitos.
  - Testes de integração com Testcontainers (PostgreSQL 16 real) validando rollback atômico via trigger no `outbox`, corrida concorrente de 10 requests com mesma `Idempotency-Key`, isolamento cross-tenant, erros RFC 9457 e uso de `idx_endpoints_event_types_gin` via `EXPLAIN`.

## Gatilhos de Revisão
- **Etapa 4 (`apps/delivery-worker`):** extrair `crypto.ts` (cifragem/decifragem AES-256-GCM de `signing_secret_encrypted`) para pacote compartilhado quando o Delivery Worker precisar decifrar segredos para assinar requisições HMAC.
- **Etapa 4 (`modules/security-egress`):** endurecer política de URL de endpoints com exigência de `https:` em produção e defesa anti-SSRF (resolução DNS única, bloqueio de faixas privadas/metadata e IP pinning).

## Evidência Esperada
- `make verify` verde (`build`, `typecheck:tests`, `lint`, `depcruise`, `test:unit` + `fast-check`, e `test:integration` em `tests/integration/ingestion-api.test.ts` contra PostgreSQL 16 via Testcontainers).
