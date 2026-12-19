# ADR-0003: Segurança Outbound (HMAC + Anti-SSRF/DNS Pinning) e Delivery Worker

- **Status:** Aceito
- **Data:** 2026-12-19
- **Escopo:** `docs/adr`, `contracts`, `modules/domain`, `modules/contracts`, `modules/security-egress`, `modules/persistence`, `modules/messaging`, `apps/ingestion-api`, `apps/delivery-worker`

## Contexto
Com os eventos persistidos atomicamente (`apps/ingestion-api`, ADR-0001) e publicados no Kafka (`apps/outbox-relay`, ADR-0002), precisamos entregar os payloads aos destinos HTTP cadastrados pelos tenants (`apps/delivery-worker`). O tráfego de saída de um motor multi-tenant de webhooks é uma superfície crítica: os destinos são fornecidos por clientes não confiáveis (risco de SSRF, DNS rebinding, redirects maliciosos e exaustão de memória por respostas gigantes) e precisam autenticar a origem das requisições sem quebrar durante rotações de segredo.

## Forças e Restrições
- **Autenticidade e rotação sem downtime:** clientes precisam validar integridade e anti-replay das entregas, inclusive durante a janela de transição de segredos.
- **Defesa em profundidade contra SSRF:** proteção contra IPs privados, loopback, link-local/metadata cloud (`169.254.169.254`), CGNAT, IPv6-mapped/NAT64/ULA/Teredo/6to4, respostas DNS mistas, DNS rebinding (TOCTOU) e redirects HTTP (`3xx`).
- **Isolamento do pool PostgreSQL e proteção do event loop/memória Node.js:** entregas externas podem levar segundos ou responder payloads arbitrários; transações de banco e buffers em memória não podem ficar abertos sem limite.
- **Compatibilidade com o schema existente:** reutilizar exatamente `V001`–`V003` (`endpoints.previous_secret_*`, `deliveries.status`, `delivery_attempts.outcome`, `UNIQUE (delivery_id, attempt_number)`) sem criar migration nova.

## Decisão
1. **Assinatura HMAC-SHA256 com janela de rotação (`modules/domain` + `modules/security-egress`):**
   - A assinatura é calculada sobre `${timestamp}.${rawBody}` (bytes exatos enviados no corpo do `POST`) usando `HMAC-SHA256` em hex minúsculo.
   - O header `X-HookGrid-Signature` usa o formato `v1=<hex>` ou `v1=<current_hex>,v1=<previous_hex>` quando `previous_secret_encrypted` existe e `previous_secret_expires_at > now`.
   - Verificação compara cada assinatura `v1=` via `crypto.timingSafeEqual` com validação de tolerância de timestamp (`DEFAULT_TIMESTAMP_TOLERANCE_SECONDS = 300`).
   - O envelope AES-256-GCM (`v1:<iv>:<tag>:<ct>`) é centralizado em `@hookgrid/security-egress` e reutilizado por `apps/ingestion-api` (cumprindo o gatilho de revisão do ADR-0001), que também expõe `POST /endpoints/:endpointId/rotate-secret`.
2. **Defesa anti-SSRF pós-resolução com DNS pinning (`modules/security-egress`):**
   - `resolveAndValidateDestination` valida URL (tamanho <= 2048, sem credenciais embutidas, esquema e porta permitidos), resolve DNS **exatamente uma vez** (`dns.promises.lookup(..., { all: true, verbatim: true })`) e valida **todos** os registros retornados via `classifyIp` (bloqueando faixas privadas/reservadas IPv4 e IPv6, incluindo IPv4-mapped `::ffff:0:0/96`, IPv4-compatible `::/96`, NAT64 `64:ff9b::/96` e `64:ff9b:1::/48`, ULA `fc00::/7`, link-local `fe80::/10`, Teredo `2001::/32` e 6to4 `2002::/16`).
   - `createSafeWebhookSender` cria um `undici.Agent` efêmero por requisição com `connect.lookup` fixado exclusivamente no registro `pinned` validado, `maxRedirections: 0`, timeouts explícitos (`headersTimeout`, `bodyTimeout`, `AbortSignal.timeout`) e leitura em streaming com destruição imediata do stream ao atingir `MAX_RESPONSE_BYTES`.
3. **Ciclo de entrega sem transação aberta durante I/O HTTP (`modules/persistence` + `apps/delivery-worker`):**
   - `claimDeliveryForAttempt` adquire `FOR UPDATE OF d`, valida a transição `ENQUEUED -> DELIVERING`, incrementa `attempt_count` e **commita a transação antes** de disparar o HTTP externo.
   - Após o resultado do `SafeWebhookSender`, `recordDeliveryOutcome` abre uma nova transação curta, valida `canTransition("DELIVERING", nextStatus)`, atualiza `deliveries` e grava `delivery_attempts`.
   - O `KafkaWebhookConsumer` usa `autoCommit: false` e só commita o offset (`offset + 1`) após processamento determinístico; mensagens já em `SUCCEEDED`/`DLQ` ou inexistentes são descartadas de forma idempotente (*at-least-once*).
4. **Boot fail-fast contra configuração insegura:**
   - Em `NODE_ENV=production`, `apps/delivery-worker` recusa iniciar se `ALLOW_HTTP_DESTINATIONS=true` ou `UNSAFE_ALLOW_PRIVATE_IPS=true`.

## Alternativas Rejeitadas
- **Validar apenas regex da URL no cadastro:** vulnerável a DNS rebinding, IPs ofuscados (decimal/hex/octal), domínios apontando para metadados internos e redirects `3xx`.
- **Substituir o hostname da URL pelo IP resolvido:** quebra TLS SNI, validação de certificado SAN e o header `Host` esperado por servidores virtuais/CDNs.
- **Segurar transação PostgreSQL aberta durante a chamada HTTP:** esgota o pool de conexões e trava locks de linha quando endpoints externos ficam lentos ou dão timeout.
- **Seguir redirects HTTP automaticamente:** permite redirecionar uma URL pública validada para `127.0.0.1` ou `169.254.169.254`, contornando a checagem inicial de SSRF.

## Consequências e Invariantes
- **Ganhos:**
  - Zero chamadas HTTP diretas fora de `modules/security-egress` (validado por `dependency-cruiser` e ESLint).
  - Proteção real contra TOCTOU/DNS rebinding, redirects para rede interna e OOM por resposta maliciosa.
  - Rotação de segredo HMAC sem quebra para receptores que verificam todas as assinaturas `v1=`.
- **Custos/Riscos aceitos:**
  - **Limites desta etapa (planejados para a Etapa 5):** sem Token Bucket Redis, Circuit Breaker, bulkheads por endpoint, consumer dedicado de `webhooks.retry`, parsing de `Retry-After` nem API de replay de DLQ. Falhas transitórias gravam `RETRY_SCHEDULED` com `next_attempt_at` calculado via `computeBackoffMs` (e `DLQ` ao atingir `max_attempts`).
- **Impacto no runtime Node:**
  - Um `undici.Agent` efêmero por requisição (`connections: 1`, `pipelining: 0`), sempre fechado em `finally`, garante zero vazamento de socket cross-tenant e zero cache de IP stale. Caso o handshake TLS vire gargalo nos testes k6 da Etapa 7, revisar para pool limitado por `(endpoint_id, ip)` com TTL curto.
  - Streaming com limite `MAX_RESPONSE_BYTES` + `res.body.destroy()` evita pressão de heap/OOM; `AbortSignal.timeout` evita sockets presos indefinidamente.
  - Concorrência limitada por `WORKER_CONCURRENCY` (`partitionsConsumedConcurrently`) e shutdown gracioso em `SIGTERM`/`SIGINT` drenando entregas em voo.
- **Invariante verificável:**
  - Propriedades `fast-check` em `modules/domain/test/webhook-signature.test.ts` e `modules/security-egress/test/ip-classifier.test.ts`.
  - Testes unitários de `secret-box`, `hmac`, `ip-classifier` e `ssrf-guard` (incluindo prova de single-resolution para DNS rebinding).
  - Testes de integração reais em `tests/integration/delivery-worker.test.ts` com Testcontainers (PostgreSQL 16 + Kafka 3.9.0 + receptor HTTP local) validando E2E, rotação HMAC, bloqueio SSRF, redirect não seguido, idempotência, retries/DLQ, truncamento de resposta gigante, recusa de boot inseguro em produção e shutdown gracioso.

## Evidência Esperada
- `make verify` verde (`build`, `typecheck:tests`, `lint`, `depcruise`, `test:unit` e `test:integration` incluindo `delivery-worker.test.ts`).
