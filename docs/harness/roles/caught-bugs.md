# Caught Bugs — HookGrid Harness

Registro curto de falhas reais barradas pelo harness (`make verify`, `depcruise`,
testes adversariais ou `reviewer`) **antes** do merge na `main`.
Regra: 3 linhas por entrada — o que quebrou, qual camada detectou e o que impede regressão.
Mantenha apenas ocorrências reais.

## Modelo para copiar

<!--
### [AAAA-MM-DD] Etapa X — Título curto da falha
- **Falha:** o que aconteceu (ou quebraria) e o impacto.
- **Detectado por:** `reviewer` | `chaos-tester` | `depcruise` | `Testcontainers` | `Toxiproxy` | `fast-check` | `vitest` | `eslint` | `tsc`
- **Prevenção permanente:** teste, regra ou check adicionado (com caminho do arquivo).
-->

## Registros

<!-- Cole novas entradas reais abaixo desta linha -->