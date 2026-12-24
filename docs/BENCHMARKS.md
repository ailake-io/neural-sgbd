# Benchmarks (medições reproduzíveis)

Máquina: 8 threads, NVMe, Linux. Rode com `./target/release/nsdb bench ...`,
`cargo bench --bench engine -- --quick` e `python3 scripts/bench_compare.py <db> <sessão> <edf>`.

## Evolução consolidada (Baseline → Ondas 1–3)

| Métrica | Baseline inicial | Atual (Ondas 1–3) | Ganho |
|---|---|---|---|
| Ingestão `1024 ch × 20 kHz × 2 s` (81.9 MB crus, incl. geração sintética) | 28.5 MB/s | **71.2–77.3 MB/s** (~1.06–1.15 s) | **~2.6×** (sustenta 1000ch@30kHz = 60 MB/s em 1 nó) |
| Importação EDF real (`S001R03.edf`, 64ch × 160Hz × 125s + 185 TALs) | 716 ms | **~199 ms** | **3.6×** |
| `query-windows` 1s (32 segs × 64ch × FFT, incl. startup) | 312 ms | **27–31 ms** (**33 ms** c/ `--car`) | **~10–11×** |
| `query-windows` 4s (fast path zone map, 0 descompressões) | 312 ms | **6 ms** | **~52×** |
| `channel_stats` 4000 amostras (Criterion) | 460–500 µs | **91.9 µs** (`realfft` + cache) | **~5.2×** |
| `bandpower` FFT 8192 (Criterion) | ~900 µs | **45.6 µs** (`realfft` f32 SIMD) | **~19.7×** |
| `delta_encode` 1M amostras (Criterion) | 2.34 ms escalar / 320 µs AVX2 | **202 µs** (AVX2) | **11.6×** vs escalar |
| `delta_decode` 1M amostras (Criterion) | ~2.0 ms escalar | **511 µs** (AVX2 prefix-sum) | **~3.9×** |
| WAL append 64ch×256 s/ fsync (Criterion) | 160–190 µs (~200 MB/s) | **21–42 µs** (~770–1500 MB/s, zero-copy + `writev`) | **~4–8×** |
| WAL read 100 frames (Criterion) | ~5.2 ms | **1.23 ms** | **~4.2×** |
| Compactação pós-flush (`nsdb compact` em S001R03) | 6.1 MB (WAL + segs) | **1.83 MB** (2.45 MB WAL removidos após verify) | **-57% disco** |

Binário release stripped atual: **6.6 MB** (inclui `realfft`, `rustyline`, SQLite bundled, Zstd, HNSW e UI web).

## Comparativo vs leitura direta de EDF (S001R03, 64ch × 125 s)

`scripts/bench_compare.py` (3 repetições Python; 1 execução nsdb):

| | Python (parse EDF cru) | nsdb `query-windows` (1s) | nsdb `query-windows` (4s, zone map) |
|---|---|---|---|
| Tempo | 22.4 ms (só parse + RMS da 1ª janela) | **27–31 ms** (startup + todos os 32 segmentos, 125 janelas × 64 canais c/ FFT/bandpower; **33 ms** c/ CAR) | **6 ms** (zone maps sem descomprimir) |
| RMS janela 0 | 52.36 µV | 52.36 µV (idêntico) | 52.36 µV |

## Comparativo DuckDB / PostgreSQL / TimescaleDB (mesmo dataset, trabalhos aproximados)

`scripts/bench_compare_dbs.py` — EDF S001R03 → CSV long-format (1.28M linhas) p/ DuckDB/PG:

| Sistema | Ingestão | Consulta | Observação |
|---|---|---|---|
| **Neural-SGBD (atual)** | `import` EDF **0.20s** | `query-windows` 1s c/ FFT **0.03s** (**0.006s** 4s zone map) | janelas/bandpower/pruning/CAR inclusos |
| DuckDB (Python) | `read_csv` sob demanda | `GROUP BY` RMS sessão inteira **0.19s** | sem FFT; lê CSV a cada query |
| PostgreSQL 18 (container efêmero) | `COPY` **0.99s** | `SELECT` RMS 1 canal (seq scan) **0.14s** | setup do container excluído |
| TimescaleDB (`pg16`, hypertable) | `COPY` **4.04s** | `SELECT` RMS 1 canal **0.17s** | overhead de hypertable no `COPY` |

Trabalhos diferem (nsdb faz FFT+bands por janela em todos os canais; DuckDB/PG/TimescaleDB só RMS agregado) —
leitura: referência de ordem de grandeza e corretude (RMS confere).

## Codecs Lossless & vs Zarr v2 (`v0.6.0`, `scripts/bench_compare_zarr.py`)

Dataset sintético **64 canais × 1000 Hz × 20 s** (2.56 MB cru `i16`, segmentos de 4 s):

| Engine / Codec | Disco (KB) | Razão | Janela 4 s (zone map) | Janela 1 s (FFT) |
|---|---:|---:|---:|---:|
| `nsdb` (`delta-zstd`) | 2140.7 | 1.17× | **5.5 ms** | 13.6 ms |
| `nsdb` (`dod-zstd`, 2ª ordem) | 1916.5 | 1.30× | **5.6 ms** | 14.2 ms |
| `nsdb` (`lpc2-zstd`, Levinson-Durbin Q12) | 1953.6 | 1.28× | **6.4 ms** | 14.8 ms |
| `nsdb` (`delta-lz4`, pure-Rust `lz4_flex`) | 2554.5 | 0.98× | **5.3 ms** | **11.5 ms** |
| `nsdb` (`auto`, melhor codec por canal) | **1904.8** | **1.31×** | **5.4 ms** | 13.2 ms |
| `zarr-v2` (`zlib-3`, leitura crua sem DSP) | 1559.3 | 1.60× | 13.6 ms | 13.6 ms |

Micro-benchmark por canal (`nsdb bench-codecs`, 40 KB cru):
- `dod-zstd`: **1.35×**, **444.9 MB/s** encode / **404.2 MB/s** decode (2× mais rápido e menor que `delta-zstd`)
- `delta-lz4`: **2 816 MB/s** encode / **2 943 MB/s** decode (hot-path / baixa latência)
- `lpc2-zstd`: **1.26×**, **280.0 MB/s** encode / **308.6 MB/s** decode (preditor adaptativo para PSD 1/f)
