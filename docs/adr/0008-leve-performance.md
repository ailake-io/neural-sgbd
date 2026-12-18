# ADR-0008 — Leveza e performance como requisitos mensuráveis

**Decisão.** Orçamentos explícitos, verificados no release:

| Dimensão | Orçamento | Como |
|---|---|---|
| Tamanho do binário | < 15 MB stripped, 1 arquivo, sem runtime (sem JVM/Python p/ rodar) | Rust, `strip`, LTO; UI em `std` (sem axum/tokio); DataFusion/Flight fora do binário núcleo |
| Memória ocioso | servidor UI < 50 MB RSS | threads sob demanda, sem pool residente |
| Ingestão hot-path | zero alocação de payload por frame no WAL (streaming+CRC incremental); `pread` (sem open/seek por bloco) | `wal.rs`, `segment.rs` |
| Stats por bloco | Goertzel por recorrência O(n) — **sem** `sin/cos` por amostra | `dsp::goertzel_power_ratio` |
| Durabilidade | group-commit configurável (`sync_every_frames`); default CLI sintético = fsync/frame, bench = sem fsync | política explícita, nunca silenciosa |
| Compressão | Zstd adaptativo (≥4 MiB → nível 1; senão 3), flush paralelo por canal | `segment.rs` |
| Bench de referência | 1024 ch × 20 kHz = 41 MB/s raw → **28.5 MB/s** medidos (incl. geração sintética, WAL 1 thread) | `nsdb bench` |

**Não-objetivos de leveza honesta.** `rusqlite/bundled` compila SQLite C
(~1 MB no binário) — aceito no MVP pela produtividade do catálogo (ADR-0002);
se o binário pesar, a troca por `redb` é localizada na crate `neuralsgbd-catalog`.
`zstd` usa a lib do sistema via `zstd-sys` (pkg-config) — em single-binary final,
empacotar com `musl` + zstd estático é passo de release (Fase 5).

**Medição.** `nsdb bench --channels 1024 --rate 20000 --seconds 2` reporta
canal·Hz, MB/s e razão de compressão; resultados vão para o README a cada release.
