# Neural-SGBD

SGBD nativo para **neurodados e BCI** — motor HTAP multi-modal em Rust, **tipo DuckDB**:
biblioteca embutida num binário único de **4.4 MB**, sem servidor obrigatório, com
UI web opcional e modo cluster distribuído.

Proposta original: [`7_sgbd_nativo_para_neurodados_motor_htap_multi_modal.md`](7_sgbd_nativo_para_neurodados_motor_htap_multi_modal.md)
· Arquitetura: [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md) · Formato: [`docs/SPEC.md`](docs/SPEC.md)
· Roadmap: [`docs/ROADMAP.md`](docs/ROADMAP.md) · Equipamentos: [`docs/EQUIPAMENTOS.md`](docs/EQUIPAMENTOS.md)

## O que já funciona (Fase 1 + extensões)

| Subsistema | Estado |
|---|---|
| WAL append-only + CRC32 por registro, group-commit, recovery pós-crash | ✅ testado (unit + `kill -9` real: 52 registros íntegros) |
| Ring buffer bounded (hot-path closed-loop) | ✅ |
| Relógio duplo `device_ts`/`ingest_ts` + drift por segmento (regressão) | ✅ |
| Segmentos imutáveis `.nsg` (flush 4 s, channel-major, Delta→Zstd, CRC/bloco, flush paralelo por canal) | ✅ |
| Zone maps por bloco (rms, clipping, flatline, linha 50/60 Hz, bandpower[5]) + **pruning antes de descomprimir** com contadores tipo `EXPLAIN` | ✅ |
| Catálogo ACID SQLite (WAL+FK): subjects/sessions/rigs/electrodes/assessments/anotações **append-only versionadas** (trigger)/segments + índices | ✅ |
| DSP no motor: `RE_REFERENCE` (CAR c/ exclusão), `BANDPOWER` (FFT), `SIGNAL_WINDOWS` | ✅ |
| **UI visual web** (`serve`): dashboard, waveform em canvas, qualidade/zone maps, bandpower por janela, escalas clínicas | ✅ sobre API real |
| **Tipo DuckDB**: biblioteca embutida `Database::open()` + CLI e shell SQL (`SELECT…`, `SIGNAL_WINDOWS(…)`) | ✅ |
| **Equipamentos**: OpenBCI Cyton (serial, feature `serial`) e WiFi (UDP), CSV de qualquer equipamento, ponte LSL→CSV; EDF de BrainProducts/g.tec/Intan/… | ✅ parsers testados s/ hardware |
| **Cluster**: nós com DB local, replicação de segmentos entre peers, consulta com fan-out deduplicado | ✅ 2 nós testados ponta-a-ponta |
| Backup consistente (`VACUUM INTO` + segmentos) e `verify` de integridade total | ✅ |

## Instalação rápida (Linux / macOS / Windows)

**Linux / macOS (Apple Silicon) — 1 linha:**
```bash
curl -fsSL https://raw.githubusercontent.com/ailake-io/neural-sgbd/main/scripts/install.sh | sh
```

**Windows (PowerShell) — 1 linha:**
```powershell
irm https://raw.githubusercontent.com/ailake-io/neural-sgbd/main/scripts/install.ps1 | iex
```

**Binários diretos nas [GitHub Releases](https://github.com/ailake-io/neural-sgbd/releases)** (com `.sha256` + wheels Python):

| Plataforma | Arquivo | Nota |
|---|---|---|
| Linux x86_64 (estático) | `nsdb-linux-x86_64-static` | musl estático (zero dependência de glibc) |
| Linux x86_64 | `nsdb-linux-x86_64` | glibc |
| macOS Apple Silicon | `nsdb-macos-arm64` | arm64 |
| Windows x86_64 | `nsdb-windows-x86_64.exe` | msvc |

Também há manifests de pacote em [packaging/homebrew/nsdb.rb](packaging/homebrew/nsdb.rb) e [packaging/scoop/nsdb.json](packaging/scoop/nsdb.json).

```bash
nsdb --db demo.nsdb ingest-synthetic --channels 64 --rate 250 --seconds 10
nsdb --db demo.nsdb serve   # UI multi-canal + WebSocket live em http://127.0.0.1:7878
```

Notas: macOS Intel (x86_64) — o runner Intel foi aposentado pelo GitHub; build local
com `cargo build --release` (requer Rust + `libzstd`). Novas releases: tag `v*` dispara
o workflow `.github/workflows/release.yml` (binários nativos Win/Mac/Linux + Linux musl + wheels Python).

## Build

Pré-requisitos: Rust ≥1.75 e `libzstd` de desenvolvimento (`libzstd-dev` no Debian/Ubuntu,
brew `zstd` no macOS). Para o conector serial OpenBCI, `libudev` (`libudev-dev`).

```bash
cargo build --release                      # binário: target/release/nsdb (4.4 MB)
cargo build --release --features serial    # + OpenBCI Cyton USB
cargo test --workspace                     # suíte completa
```

## Quickstart

```bash
BIN=./target/release/nsdb
$BIN --db demo.nsdb ingest-synthetic --channels 64 --rate 250 --seconds 12
$BIN --db demo.nsdb serve                  # UI visual → http://127.0.0.1:7878
$BIN --db demo.nsdb segments
$BIN --db demo.nsdb query-windows --session sess-demo-001 --duration-s 1 --step-s 1
$BIN --db demo.nsdb shell                  # REPL estilo duckdb
$BIN --db demo.nsdb verify
```

### Com dados reais (PhysioNet EEGMMIDB já baixado em `datasets/`)

```bash
bash datasets/download.sh                  # (re)baixa S001 R01/R03/R05/R06 se necessário
$BIN --db eeg.nsdb import-edf --file datasets/eegmmidb-S001/S001R03.edf \
     --session sess-s001-r03 --subject S001 --protocol EEGMMIDB
$BIN --db eeg.nsdb serve                   # abra a UI e escolha a sessão
python3 scripts/validate_edf.py eeg.nsdb sess-s001-r03 datasets/eegmmidb-S001/S001R03.edf
# RMS independente (Python): 52.36 µV == RMS nsdb: 52.36 µV ✔
```

### Gravando de equipamento

```bash
$BIN --db eeg.nsdb record --source openbci-serial:/dev/ttyUSB0 --session s1 --max-seconds 60
$BIN --db eeg.nsdb record --source openbci-udp:0.0.0.0:12345 --session s1
$BIN --db eeg.nsdb record --source csv:export.csv --rate 250 --session s1
$BIN devices                               # matriz de equipamentos na CLI
```

### Cluster (2 nós)

```bash
$BIN --db nodeA.nsdb serve --port 7878 --node-id node-a --peers http://127.0.0.1:7879 &
$BIN --db nodeB.nsdb serve --port 7879 --node-id node-b --peers http://127.0.0.1:7878 &
$BIN --db nodeA.nsdb ingest-synthetic --session s1 --peers http://127.0.0.1:7879   # replica p/ B
$BIN --db vazio.nsdb query-windows --session s1 --peers http://127.0.0.1:7878,http://127.0.0.1:7879  # fan-out
```

### Embutido, tipo DuckDB (Rust)

```rust
use neuralsgbd::Database;
let db = Database::open("meu.nsdb")?;
let report = db.ingest_synthetic_default(64, 1000, 10)?;
let windows = db.query_windows("sess-demo-001", 1.0, 1.0, 0.01)?; // c/ pruning
```
Ver `examples/demo_embedded.rs` (`cargo run --example demo_embedded`).

## Números medidos (esta máquina: 8 threads, NVMe)

| Métrica | Resultado |
|---|---|
| Binário release stripped | **4.4 MB**, 1 arquivo, sem runtime |
| Ingestão 1024 ch × 20 kHz (81.9 MB, WAL s/ fsync + flush paralelo, incl. geração sintética) | **28.5 MB/s** · compressão 1.46× |
| Importação EDF real (S001R03: 64 ch × 160 Hz × 125 s) | 716 ms · compressão **1.6×** · RMS validado vs Python (Δ=0.00 µV) |
| Crash `kill -9` durante ingestão | WAL íntegro (CRC), 0 registros confirmados perdidos |
| Testes | 22 testes unitários + integração CLI/UI/cluster/backup |

## SQL completo (opcional, DataFusion)

```bash
cargo build --release --features datafusion   # binário ~73 MB (padrão segue 4.5 MB)
./target/release/nsdb --db eeg.nsdb sql \
  "SELECT session_id, avg(bandpower_alpha) FROM signal_windows GROUP BY session_id"
./target/release/nsdb --db eeg.nsdb sql \
  "SELECT s.subject_id, a.scale, a.score FROM sessions s JOIN assessments a ON a.subject_id=s.subject_id"
./target/release/nsdb --db eeg.nsdb align --primary eeg1000 --secondary emg250 --target-rate 500
./target/release/nsdb --db eeg.nsdb split --ratio 0.8 --seed 42
```

Tabelas SQL: `subjects`, `sessions`, `assessments`, `segments`, `signal`
(amostra a amostra), `signal_windows` (janelas c/ pruning + bandpower).
UDAFs: `bandpower(value_uv, taxa, lo, hi)` e `car_mean(v)` — RE_REFERENCE em SQL:
`value_uv - car_mean(value_uv) OVER (PARTITION BY session_id, segment_file, sample_idx)`;
excluir canais (EOG): `car_mean(CASE WHEN channel_name LIKE 'EOG%' THEN NULL ELSE value_uv END) OVER (...)`.

Transporte (mesma feature): `nsdb flight --addr 127.0.0.1:7879` (Arrow Flight SQL,
cliente em `crates/neuralsgbd-datafusion/examples/flight_client.rs`) e
`nsdb pgwire --addr 127.0.0.1:5433` (PostgreSQL wire, somente-leitura — DBeaver/Grafana/psql).

Conformidade com o protocolo BMI do lab. Nicolelis: **[`docs/NICOLELIS_PROTOCOL.md`](docs/NICOLELIS_PROTOCOL.md)**
(mapa requisito→banco, lacunas: spike units, streaming p/ decodificadores externos,
1000ch@30kHz num nó). Benchmarks: [`docs/BENCHMARKS.md`](docs/BENCHMARKS.md).

## Python SDK (PyO3/Maturin — dicts nativos, NumPy, PyArrow e MNE)

```bash
pip install .   # ou: maturin develop --release --manifest-path python/Cargo.toml
```
```python
import neuralsgbd, numpy as np

with neuralsgbd.open("demo.nsdb") as db:
    db.ingest_array("s1", np.random.randn(8, 1000).astype(np.float32) * 50, 250.0)
    sig = db.read_signal("s1")                       # sig["data"] -> np.ndarray (8, 1000) float32
    win = db.query_windows("s1", car=True)           # dict Python nativo
    tbl = db.to_arrow("s1")                          # pyarrow.Table (Polars/DuckDB/Pandas)
    raw = db.to_mne("s1")                            # mne.io.RawArray c/ anotações
    with db.open_session("live", ["Cz", "Pz"], 250.0) as w:
        w.append_samples(0, np.zeros((2, 25), dtype=np.int16))
        frames = w.wait_since(0, timeout_ms=50)      # closed-loop < 1 ms (Condvar, sem GIL)
```
Stubs de tipagem completos em `python/neuralsgbd.pyi`.

### Streaming closed-loop (< 1 ms) e conectores live

- **WebSocket RFC 6455:** `ws://127.0.0.1:7878/api/ws/live?session=s1` (acorda via `LiveHub`/`Condvar` assim que frames chegam por `POST /api/ingest-frame`, `SessionWriter` ou `record`).
- **Arrow Flight live subscribe:** `SUBSCRIBE s1 [LIMIT N]` no `nsdb flight` (feature `datafusion`).
- **Conectores live:** `record --source tcp:127.0.0.1:16572` (ponte universal LSL/BrainFlow/Python sem lib C) e `--source lsl:<nome>` (feature `lsl`, `liblsl` nativo).

## Limites honestos / roadmap

- **SQL completo + Arrow Flight** = Fase 4 (DataFusion como adaptador; ver
  ADR-0003/0009). Hoje: subconjunto SQL do catálogo + `SIGNAL_WINDOWS` no shell.
  UDFs `RE_REFERENCE`/`BANDPOWER`, Flight SQL e pgwire são a Fase 4b.
- **Cluster-2**: descoberta/gossip, Raft do catálogo, failover de escrita.
  Hoje: lista estática de peers, replicação idempotente de segmentos, fan-out.
- **LSL nativo** (liblsl) e BLE por fabricante: evolução sobre a trait
  `NeuroSource` — hoje via ponte `scripts/lsl_to_csv.py` / arquivos.
- **SIMD, io_uring, HNSW, LPC, Python (PyO3)**: Fase 5 (ver `docs/ROADMAP.md`).
- Unidades internas: µV inteiros (i16). Taxa única por sessão no MVP.
