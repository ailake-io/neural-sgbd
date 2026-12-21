# Roadmap — Neural-SGBD

## Fase 1 — Núcleo durável (MVP atual) ✅/🚧
- [x] WAL append-only + CRC32 + recovery (trunca cauda corrupta)
- [x] Ring buffer bounded (hot path closed-loop)
- [x] Relógio duplo `device_ts`/`ingest_ts` + drift por segmento
- [x] Flush 4 s → segmentos imutáveis channel-major `.nsg`
- [x] Delta(i16)+Zstd, CRC32 por bloco
- [x] Zone maps: rms, p2p, clipping, flatline, line-noise 50/60, bandpower[5]
- [x] Catálogo SQLite: subjects/sessions/rigs/electrodes/assessments/annotations(+trigger append-only)/segments
- [x] DSP: `re_reference_car`, FFT+`bandpower`, `signal_windows`
- [x] CLI: `init`, `ingest-synthetic`, `segments`, `query-windows` (pruning), `verify`, `bench`, `recover`
- [x] **UI visual web embutida** (`nsdb serve`, ADR-0006): dashboard, gráfico de sinal (canvas), tabela de qualidade/zone maps, bandpower por janela, botão de ingestão sintética — sobre API JSON real, não mock
- [x] Testes: roundtrip WAL/segmento, corrupção, CAR, bandpower, pruning
- [x] Crash simulado: kill -9 durante ingestão → `recover`+`verify` sem perda dos frames confirmados

## Fase 2 — Compressão/índices experimentais
- [ ] LPC vs Delta vs Delta-of-Delta: benchmark de razão×CPU em EEG real (EDF público)
- [~] Zstd nível adaptativo por tamanho de bloco (feito); LZ4 frame p/ blocos quentes pendente
- [x] Bitmap `missing_channels` no header (canais podados/ausentes); zone maps agregados por sessão pendentes
- [ ] `EXPLAIN ANALYZE` textual (blocos lidos/pulados, bytes) — base já sai em `query-windows --explain`

## Fase 3 — Multi-modal e importadores
- [x] `ALIGN_NEAREST` multi-taxa/multi-stream via timeline de ingestão (`nsdb align`, DSP testado)
- [x] Importador EDF/EDF+ (+anotações TAL); CSV via conector `record`
- [x] Importador BDF (24-bit); Zarr (leitura) pendente
- [x] `SPLIT BY subject_id RATIO SEED` determinístico (`nsdb split`)
- [x] Anotações: consulta `AS OF` + CLI `annotate`/`annotations --as-of`

## Fase 4 — SQL & rede
- [x] Apache DataFusion (feature `datafusion`, crate `neuralsgbd-datafusion`): tabelas do catálogo
      (JOIN longitudinal em SQL), provedor `signal` (scan de segmentos) e `signal_windows`
      (DSP pushdown com pruning+bandpower). Binário com a feature: ~73 MB (padrão segue 4.5 MB)
- [x] UDAFs `bandpower` e `car_mean` (GroupsAccumulator p/ window) no DataFusion —
      RE_REFERENCE = `v - car_mean(v) OVER (PARTITION BY session,segment,sample)`, provado (média CAR = 0)
- [x] Apache Arrow Flight SQL: servidor `nsdb flight` + cliente de teste (`examples/flight_client.rs`, 2 linhas ✔)
- [x] pgwire: servidor `nsdb pgwire` somente-leitura com simple **e extended** query protocol (provado com `psql \bind` + parâmetros tipados); metadados Flight SQL idem. Pendente: `PREPARE` via simple query (stateless) e prepared statements Flight
- [~] Consulta-alvo da proposta: equivalente executável via SQL (`signal_windows`+JOINs+UDAF);
      forma literal NeuroSQL (`SIGNAL_WINDOWS(...)` como UDTF) segue pendente (DataFusion 44 não tem UDTF estável)

## Fase 5 — Benchmarks & otimização
- [~] Benchmarks executados: nsdb vs EDF cru, DuckDB, PostgreSQL 18 e TimescaleDB (`scripts/bench_compare*.py`); vs Zarr pendente
- [x] SIMD AVX2 em delta_encode/somas de channel_stats (fallback escalar; 7.3× no delta); NEON/FFT vetorizada pendentes
- [ ] io_uring (Linux): desenho pronto em `docs/SCALE_DESIGN.md` (kernel deste ambiente habilitado), implementação pendente
- [x] HNSW cross-window (`nsdb similar`, hnsw_rs sobre bandpower); cross-subject/multi-sessão pendente
- [x] Python SDK via PyO3/Maturin (`python/`, provado no CPython 3.14)

## Critério de pronto por fase
Código + testes automatizados + benchmark reproduzível commitado em `benches/`
(`cargo bench` ou `nsdb bench`). Nenhuma fase começa sem a anterior verde.
