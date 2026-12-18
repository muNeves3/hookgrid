# ADR-XXXX: [Título curto da decisão]

- **Status:** Proposto | Aceito | Substituído por ADR-YYYY
- **Data:** AAAA-MM-DD
- **Escopo:** [ex.: apps/outbox-relay, modules/persistence]

## Contexto
Qual problema técnico ou requisito de escala/confiabilidade exige esta decisão agora?

## Forças e Restrições
- [ex.: Latência p99 alvo, custo operacional, impacto no event loop/memória do Node, compatibilidade cloud]

## Decisão
Descrição direta e inequívoca do que será implementado.

## Alternativas Rejeitadas
- **Opção A:** por que foi descartada (trade-off objetivo).
- **Opção B:** por que foi descartada (trade-off objetivo).

## Consequências e Invariantes
- **Ganhos:** [...]
- **Custos/Riscos aceitos:** [...]
- **Impacto no runtime Node:** [ex.: bloqueio de CPU, pool de conexões, streaming/timeout, backpressure]
- **Invariante verificável:** [regra que vira teste automatizado, `dependency-cruiser`, ESLint ou `fast-check`]

## Evidência Esperada
[Benchmark k6, teste Testcontainers (Node)/Toxiproxy ou métrica Grafana que valida a decisão]