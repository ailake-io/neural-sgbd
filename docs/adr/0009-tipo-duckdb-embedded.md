# ADR-0009 — Experiência tipo DuckDB: embedded-first, servidor opcional

**Contexto.** Requisito: "tem que ser tipo duckdb". DuckDB vence por ser
biblioteca embutida single-file, zero-admin, SQL direto no processo do app.

**Decisão.** Hierarquia de interfaces invertida em relação a SGBDs cliente/servidor:

1. **Biblioteca embutida Rust (primária):** `neuralsgbd::Database::open(path)` —
   `ingest_*`, `query_windows`, `segments`, `verify` no mesmo processo, sem rede.
   É o caminho "tipo DuckDB" para apps Rust.
2. **CLI/REPL estilo duckdb:** `nsdb --db X shell` com prompt, `.help/.tables/.exit`
   e subconjunto SQL (`SELECT * FROM segments|sessions|subjects|assessments
   [WHERE ...]`) + verbos `SIGNAL_WINDOWS(...)`. Um comando `-c` não-interativo
   acompanha o shell.
3. **UI web + cluster (opcionais):** `serve` só quando há visual/cluster; nada no
   caminho embedded depende de rede, browser ou servidor.
4. **Python (Fase 5, priorizada):** bindings PyO3/Maturin espelhando a API
   embutida (`import neuralsgbd; db=neuralsgbd.connect(...)`) — mesmo padrão DuckDB.

**O banco "arquivo único":** hoje `--db` aponta para um diretório (catálogo+WAL+
segmentos) tratado como *um* banco pelo usuário. Um contêiner único `.nsdb`
(zip/tar de segmentos com manifesto) é evolução de formato (Fase 5) — a API de
abertura não muda.

**Limite honesto.** "Tipo DuckDB" aqui é modelo de uso (embedded, zero-admin,
SQL-sobre-o-formato-próprio), não compatibilidade SQL completa: isso exige
DataFusion (Fase 4, ADR-0003). O subconjunto SQL do shell cobre o catálogo;
consultas NeuroSQL completas (JOIN + DSP pushdown) chegam com o planner.
