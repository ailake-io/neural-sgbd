# Roadmap — Neural-SGBD

## Fase 1 — Núcleo durável (v0.1–v0.2) ✅
- [x] WAL append-only + CRC32 + recovery (trunca cauda corrupta) + group-commit + `io_uring` opcional
- [x] Ring buffer bounded + `LiveHub` (`Condvar` wakeup < 1 ms) para closed-loop
- [x] Relógio duplo `device_ts`/`ingest_ts` + drift por segmento
- [x] Flush → segmentos imutáveis channel-major `.nsg` com footer `NIDX` (1 `pread` p/ 1024ch)
- [x] Delta(i16)+Zstd, CRC32 por bloco + escalas físicas por canal (`f32` µV)
- [x] Zone maps: rms, p2p, clipping, flatline, line-noise 50/60, bandpower[5]
- [x] Catálogo SQLite: subjects/sessions/rigs/electrodes/assessments/annotations(+trigger append-only)/segments
- [x] DSP: `re_reference_car`, `realfft` f32 SIMD (`bandpower`), `signal_windows`, blanking de artefato, critério de Shannon `k ≤ 1.85`
- [x] **UI visual web embutida** (`nsdb serve`, ADR-0006): waveform multi-canal (zoom/pan/CAR/marcadores), osciloscópio live (WebSocket RFC 6455 / SSE), qualidade, bandpower, SQL, abas **Blindsight** (mapa retinotópico de fosfenos + calculadora Shannon), **Neuralink N1** (saúde de eletrodos/threads + telemetria + `.nse`/`.nss`) e **Segurança & Operação** (RBAC + auditoria + `.nsdb`)

## Fase 2 — Compressão adaptativa & índices (v0.6.0) ✅
- [x] Codecs lossless por bloco (`delta-zstd`, `dod-zstd`, `lpc2-zstd` Levinson-Durbin Q12, `delta-lz4` via `lz4_flex` e `auto`) + `nsdb bench-codecs`
- [x] Zstd nível adaptativo por tamanho de bloco + LZ4 pure-Rust para hot-path
- [x] Bitmap `missing_channels` no header + **zone maps agregados por sessão** (`nsdb zone-map`, 0 blocos descomprimidos)
- [x] **`EXPLAIN ANALYZE`** textual completo (`nsdb explain`: plano, pruning %, bytes economizados, codecs, latência)

## Fase 3 — Multi-modal, Conectores & Neuralink (v0.3–v0.4) ✅
- [x] `ALIGN_NEAREST` multi-taxa/multi-stream via timeline de ingestão (`nsdb align`)
- [x] Importadores unificados (`nsdb import`): EDF/EDF+, BDF (24-bit), CSV, Zarr v2; exportação `.csv`/`.npy`
- [x] Conectores streaming: `tcp:<addr>`, `lsl:<nome>` (`--features lsl`), OpenBCI UDP/serial
- [x] `SPLIT BY subject_id RATIO SEED` determinístico (`nsdb split`)
- [x] Anotações & mapa de fosfenos: consulta temporal `AS OF` + triggers append-only
- [x] **Suporte 100% Neuralink N1 Telepathy & Blindsight** ([NEURALINK_PROTOCOL.md](NEURALINK_PROTOCOL.md)): segmentos binários `.nse` (spikes/snippets) e `.nss` (estimulação com zone map de segurança Shannon), `electrode_health`, `device_telemetry`, `phosphene_map`, `psychophysics_trials`, `streams` multi-taxa
- [x] Import/export **BIDS v1.9 (EEG-BIDS / iEEG-BIDS)** (`nsdb export-bids` / `import-bids` + `write_edf`) e **NWB 2.7** (`nsdb export-nwb` + Python `db.to_nwb()`)

## Fase 4 — SQL, Tempo Real & SDK Python (v0.2–v0.3) ✅
- [x] Apache DataFusion (`--features datafusion`): todas as tabelas do catálogo (incluindo Neuralink), `signal`, `signal_windows`, UDAFs `bandpower` e `car_mean`, filter pushdown + streaming
- [x] Apache Arrow Flight SQL (`nsdb flight`) + live `SUBSCRIBE <session>` + WebSocket RFC 6455 (`/api/ws/live`)
- [x] pgwire (`nsdb pgwire`) com simple e extended query protocol
- [x] Python SDK via PyO3/Maturin (`python/`): dicts nativos, NumPy, `SessionWriter`, `to_arrow()`, `to_mne()`, `pack`/`unpack`, `create_api_key`/`audit_log`, wheels pré-compiladas Linux/macOS universal2/Windows

## Fase 5 — Benchmarks & Otimização ✅/🚧
- [x] SIMD AVX2 (`delta_encode`, `delta_decode`, `sums`) + **ARM NEON** (`delta_encode_neon`, `sums_neon`) + `realfft` SIMD (~20× na FFT)
- [x] `io_uring` (Linux) no WAL (`--features io-uring`, fallback std automático)
- [x] HNSW cross-window e **cross-subject persistido** (`nsdb similar-all`)
- [x] Benchmarks executados vs EDF cru, DuckDB, PostgreSQL 18, TimescaleDB e **Zarr v2** (`scripts/bench_compare_zarr.py`, `docs/BENCHMARKS.md`)

## Fase 6 — Produção, Segurança & Operação (v0.5.0) ✅
- [x] **Segurança clínica/RBAC:** `api_keys` (hash SHA-256 + `read`/`ingest`/`admin`), enforcement em `nsdb serve` (`--require-auth`, `--api-key`, `Authorization: Bearer`, `X-API-Key`, `?token=`), trilha de auditoria `audit_log` append-only com triggers anti-UPDATE/DELETE
- [x] **TLS nativo (HTTPS/WSS):** `--features tls` (`rustls` + `--tls-cert` + `--tls-key`)
- [x] **Container em arquivo único `.nsdb` (`NSDB1`):** `nsdb pack` / `unpack` / `inspect-archive` com Zstd adaptativo + CRC32 + proteção contra path traversal
- [x] **Backup incremental, restore & retenção:** `nsdb backup --incremental`, `nsdb restore` (arquivo `.nsdb` ou diretório), `nsdb retention --keep-sessions/--keep-days [--dry-run]`
- [x] **Distribuição multiplataforma:** instaladores 1-linha (`install.sh`/`install.ps1`), Homebrew/Scoop, Linux estático `musl`, macOS ARM64 + Intel x86_64, Windows x86_64, Python wheels universal2

## Fase 7 — Escala / Cluster-2 HA (v0.7.0, desenho em `docs/SCALE_DESIGN.md`) ✅
- [x] Sharding intra-sessão local + replicação binária paralela + `replicate-sharded`
- [x] Placement distribuído direto na ingestão (`--shard-targets local,http://...` + `--raft-nodes`)
- [x] Consenso Raft do catálogo (`src/cluster.rs`: `RequestVote`, `AppendEntries`, quorum `N/2+1` split-brain safe, snapshots `VACUUM INTO`) + gossip/saúde de peers + failover automático de escrita (`propose_with_failover`) + replicação incremental de WAL (`POST /api/internal/replicate-wal-chunk`, CRC32 + offset exato)

## Fase 8 — GA & Endurecimento (v1.0.0) ✅
- [x] Fuzz/soak tests contínuos (`tests/fuzz_soak.rs`: fuzzing zero-panic em EDF/BDF/WAL/`.nsg`/`.nse`/`.nss`/`.nsdb` + soak multi-thread de 25 ciclos de crash-recovery e 4 codecs)
- [x] Otimizações pré-GA: `write_edf` com `BufWriter` zero-copy (~75×), `Catalog::open` via `PRAGMA user_version` (pula 22 DDLs), DSP 1024ch paralelo por canal, cache HNSW por fingerprint e Raft compacto
- [x] Congelamento SemVer 1.x dos formatos em disco (`NSG1`/`NSE1`/`NSS1`/`NSDB1`/`WAL`) em `docs/SPEC.md`
- [x] Workflow de publicação oficial (`.github/workflows/publish.yml`: PyPI Trusted Publisher + crates.io) + manifestos Homebrew (ARM64/Intel) e Scoop
