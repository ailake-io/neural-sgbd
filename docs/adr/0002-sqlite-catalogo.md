# ADR-0002 — SQLite apenas para o catálogo relacional

**Contexto.** Proposta cita redb/RocksDB/SQLite "apenas para metadados".
**Decisão.** SQLite (rusqlite bundled) para subjects/sessions/assessments/annotations.
**Motivo.** Requisito central é join longitudinal (sinal × escala clínica × sessão);
SQL declarativo + transações já prontos custam menos que um planner próprio.
redb fica como alternativa se o catálogo virar KV puro. O sinal NUNCA vai para o SQLite.
Integridade: FK on, WAL mode, trigger append-only em `annotations`.
