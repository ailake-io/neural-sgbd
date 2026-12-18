# 07. SGBD Nativo para Neurodados e BCI (Motor HTAP Multi-Modal)

## Contexto e Problema Científico
Enquanto bancos relacionais (PostgreSQL) sofrem com *overhead* de tuplas e *vacuum* para sinais contínuos em kHz, e bancos de séries temporais comuns (TimescaleDB, InfluxDB, QuestDB) não entendem topologia de eletrodos, *clock drift* entre sensores nem operações de DSP no motor, a pesquisa moderna em BCI enfrenta um volume crescente e heterogêneo:
* Um implante ou arranjo denso de **1.024 canais a 20 kHz em 16 bits** gera cerca de **41 MB/s brutos (~147 GB/hora por paciente)**.
* Em protocolos clínicos e de reabilitação (como os trabalhos de Nicolelis, Bastos-Filho, Castellano e Morya), é necessário cruzar esse fluxo contínuo com **sEMG em outra taxa**, **IMUs**, **eventos de VR/FES**, **re-referenciamento dinâmico** e **escalas clínicas longitudinais** (WISCI, ASIA, Fugl-Meyer, resposta a tDCS) ao longo de meses.

## Visão do Projeto (MVP)
Construir um **SGBD de verdade** (motor de armazenamento, durabilidade, índices, otimizador de consultas e protocolo de rede) operando em modo **embutido** (single-binary local, estilo DuckDB/SQLite) ou **servidor**, combinando cinco subsistemas:

1. **Ingestão *Hot Path* (WAL + Ring Buffer):**
   * *Write-Ahead Log* (WAL) *append-only* com checksum por quadro para evitar perda de sessão em caso de falha de energia.
   * Buffer circular *lock-free* em memória para leituras de *closed-loop* em janelas deslizantes (baixa latência, sem esperar gravação em disco).
   * **Relógio duplo (*dual-clock*):** grava `device_ts` e `ingest_ts` com coeficientes de *offset* e *drift* linear por segmento.
2. **Motor de Segmentos Imutáveis (*Warm/Cold*):**
   * *Flush* automático em chunks temporais imutáveis (ex.: blocos de 1 a 10 segundos).
   * Layout híbrido (*channel-group blocks*) otimizado tanto para ler todos os canais de uma janela curta quanto 1 canal ao longo de horas.
   * Compressão sem perda voltada ao sinal: codificação preditiva leve (Delta/LPC) seguida de Zstd/LZ4.
3. **Catálogo Relacional com ACID/MVCC:**
   * Tabelas transacionais integradas para `subjects`, `sessions`, `sensor_rigs` (coordenadas 3D e referência original), `clinical_assessments` e `annotations` (**append-only versionadas** sem reescrever o sinal bruto).
4. **Índices Nativos de Neurofisiologia:**
   * **Zone maps de qualidade por chunk:** cabeçalho pré-computado com `rms`, `peak_to_peak`, ruído de rede (50/60 Hz), `clipping_ratio`, impedância e *bitmap* de canais ausentes/*flatline*, permitindo pular blocos ruins sem descomprimir.
   * **Esboços espectrais (*bandpower sketches*):** resumo pré-calculado de delta, teta, alfa/mu, beta e gama.
   * **Índice espacial de eletrodos** e suporte futuro a **índice vetorial (HNSW)** para busca *cross-subject*.
5. **Execução com *DSP Pushdown* e Protocolo de Rede:**
   * Funções vetorizadas em SIMD (AVX2/NEON) dentro do motor: `RE_REFERENCE`, `BANDPOWER`, `SIGNAL_WINDOWS`, `ALIGN_NEAREST` e `SPLIT BY subject_id`.
   * Transporte *zero-copy* via **Apache Arrow Flight SQL** (direto para NumPy, Polars, DuckDB e PyTorch) + camada opcional **`pgwire`** para compatibilidade com DBeaver/Grafana/SQLAlchemy.

## Melhores Stacks Recomendadas
* **Linguagem Core:** **Rust** (zero pausas de *garbage collector* na ingestão contínua, controle fino de memória e segurança de concorrência).
* **Parser, Planner e Otimizador SQL:** **Apache DataFusion** (evita reescrever um compilador SQL do zero e permite acoplar operadores customizados e *chunk pruning*).
* **Formato em Memória e Rede:** **Apache Arrow** e **Arrow Flight SQL**.
* **Catálogo MVCC/ACID:** **`redb`**, **RocksDB** ou **SQLite** embutido apenas para metadados, anotações e tabelas clínicas.
* **I/O de Disco e Concorrência:** *memory-map* / `io_uring` (Linux) + *ring buffers lock-free* (`rtrb` ou `crossbeam`).
* **SDK Científico:** bindings em **Python** via **PyO3 / Maturin**.
* **Compressão e SIMD:** `zstd`, `lz4_flex` e `std::simd` (ou `wide`).

## Exemplo de Consulta Alvo (Dialeto NeuroSQL)
```sql
SELECT
    s.subject_id,
    w.window_start,
    RE_REFERENCE(w.channels, 'CAR', exclude => ['EOG1', 'EOG2']) AS eeg_car,
    BANDPOWER(w.channels, 8.0, 12.0) AS mu_power,
    ALIGN_NEAREST(emg.channels, target_rate => 250) AS semg_aligned,
    a.score AS fugl_meyer_score
FROM SIGNAL_WINDOWS(rehab_eeg, duration => '4s', step => '1s') w
LEFT JOIN rehab_semg emg ON emg.session_id = w.session_id
JOIN clinical.sessions s ON s.session_id = w.session_id
JOIN clinical.assessments a ON a.subject_id = s.subject_id
WHERE
    s.protocol = 'MI_FES_STROKE'
    AND w.quality.clipping_ratio < 0.01
    AND w.quality.missing_channels = 0
SPLIT BY s.subject_id RATIO (0.8, 0.2) SEED 42;
```

## Roteiro de MVP e Primeiros Passos
1. **Durabilidade e Armazenamento:** implementar o `WAL` com checksum, gravação de quadros `device_ts/ingest_ts`, *flush* em chunks imutáveis de 4 segundos e recuperação automática após *crash* simulado (`kill -9`).
2. **Compressão e Índices de Cabeçalho:** adicionar codificação *Delta/LPC + Zstd* e *zone maps* (`rms`, `flatline`, `clipping`, `line_noise`, `bandpower`), exibindo estatísticas de blocos pulados no `EXPLAIN ANALYZE`.
3. **Catálogo Relacional e Anotações:** integrar as tabelas ACID (`subjects`, `sessions`, `sensor_rigs`, `annotations`, `assessments`) e validar *joins* longitudinais sem mutar os blocos brutos.
4. **Camada SQL/Arrow:** plugar o motor ao **Apache DataFusion**, implementar as primeiras UDFs/UDTFs vetorizadas (`RE_REFERENCE`, `BANDPOWER`, `SIGNAL_WINDOWS`) e expor via **Arrow Flight SQL**.
5. **Suíte de Benchmarks:** comparar contra PostgreSQL/TimescaleDB, DuckDB e leitura direta de Zarr/EDF em datasets públicos de EEG em 5 métricas: **taxa de ingestão (canais × Hz)**, **latência p99 de leitura em janela deslizante**, **taxa de compressão sem perda**, **tempo de query com filtro de artefato** e **uso de RAM**.