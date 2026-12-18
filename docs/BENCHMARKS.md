# Benchmarks (medições reproduzíveis)

Máquina: 8 threads, NVMe, Linux. Rode com `./target/release/nsdb bench ...` e
`python3 scripts/bench_compare.py <db> <sessão> <edf>`.

## Ingestão sintética (WAL sem fsync/frame + flush paralelo, inclui geração)

| Config | Resultado |
|---|---|
| 1024 ch × 20 kHz × 2 s (81.9 MB crus) | **28.5 MB/s** wall, compressão 1.46× |
| 1024 ch × 20 kHz × 1 s (41 MB) | 12.4 MB/s (overheads fixos dominam em corridas curtas) |

Leitura honesta: ~40 MB/s crus (1024×20k×16b) **não** é sustentado num nó hoje;
o gargalo restante é WAL single-thread + geração sintética do bench. Ver
`docs/NICOLELIS_PROTOCOL.md` (R10) p/ o regime 1000ch@30kHz.

## Comparativo vs leitura direta de EDF (S001R03, 64ch × 125 s)

`scripts/bench_compare.py` (3 repetições Python; 1 execução nsdb):

| | Python (parse EDF cru) | nsdb `query-windows` |
|---|---|---|
| Tempo | 22.4 ms (só parse + RMS da 1ª janela) | 312 ms (startup do processo + **todos** os 32 segmentos, 31 janelas × 64 canais com FFT/bandpower por janela) |
| RMS janela 0 | 52.36 µV | 52.36 µV (idêntico) |

A comparação é conservadora contra o nsdb (escopos diferentes); serve como
sanidade de corretude e ordem de grandeza, não como ranking. A suíte completa
vs PostgreSQL/TimescaleDB/DuckDB (Fase 5) segue no roadmap — não foi executada
neste ambiente.

## Comparativo DuckDB / PostgreSQL (mesmo dataset, trabalhos aproximados)

`scripts/bench_compare_dbs.py` — EDF S001R03 → CSV long-format (1.28M linhas) p/ DuckDB/PG:

| Sistema | Ingestão | Consulta | Observação |
|---|---|---|---|
| **Neural-SGBD** | import-edf **0.70s** | query-windows 31 janelas c/ FFT **0.15s** | janelas/bandpower/pruning inclusos |
| DuckDB (Python) | read_csv sob demanda | GROUP BY RMS sessão inteira **0.19s** | sem FFT; lê CSV a cada query |
| PostgreSQL 18 (container efêmero) | COPY **0.99s** | SELECT RMS 1 canal (seq scan) **0.14s** | setup do container excluído |

Trabalhos diferem (nsdb faz FFT+bands por janela; DuckDB/PG só RMS agregado) —
leitura: mesma ordem de grandeza, sem ranking.

TimescaleDB (hypertable por `sample_idx`, `scripts/bench_timescale.py`, imagem
`timescale/timescaledb:latest-pg16`): COPY **4.04s** (overhead de hypertable vs
0.99s do PG puro), SELECT RMS 1 canal **0.17s**, RMS 61.35µV confere com o PG.

## Micro-benchmarks (Criterion, `cargo bench --bench engine`)

| Bench | Tempo | Nota |
|---|---|---|
| `channel_stats` 4000 amostras | ~460–500 µs | FFT do esboço domina; somas AVX2 não mudam o total |
| `delta_encode` 1M amostras | **0.32 ms** (AVX2) | era 2.34 ms escalar → **7.3×** |
| `delta_decode` 1M | ~2.0 ms | prefix-sum escalar (SIMD futuro) |
| `bandpower` FFT 8192 | ~0.9 ms | |
| WAL append 64ch×256 s/ fsync | ~0.16–0.19 ms/frame | ~200 MB/s single-thread |

## Importação EDF real

S001R03 (2.5 MB EDF → 32 segmentos): **716 ms**, compressão **1.6×**, WAL+segmentos
6.1 MB no banco. Backup completo do banco de 4 sessões (8.7 MB EDF): verificado OK.
