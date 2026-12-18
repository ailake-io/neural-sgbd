# Arquitetura — Neural-SGBD

> SGBD nativo para neurodados/BCI, motor HTAP multi-modal. Documento de proposta original:
> `7_sgbd_nativo_para_neurodados_motor_htap_multi_modal.md`.

## 1. Princípios

1. **O sinal bruto é imutável.** Anotações, re-referenciamento, filtros e escalas clínicas
   nunca reescrevem segmentos. Tudo é derivado/versionado sobre o bruto.
2. **Durabilidade antes de performance.** Nenhum quadro é confirmado sem WAL+checksum.
3. **Pruning antes de descompressão.** Zone maps no cabeçalho decidem pular blocos.
4. **Motor independente de SQL.** DataFusion/Arrow Flight entram como adaptadores sobre
   uma camada de storage/DSP estável — não o contrário (ver ADR-0003).
5. **Um formato, dois acessos.** Blocos por canal servem tanto "1 canal × horas"
   quanto "todos os canais × janela curta" sem transpose.
6. **Relógio duplo sempre.** Todo dado carrega `device_ts` e `ingest_ts`; drift linear
   por segmento. Nunca confiar em um relógio só.

## Requisitos transversais (ADR-0006..0009)

- **Tipo DuckDB (embedded-first):** biblioteca embutida no processo é a interface
  primária; CLI/REPL estilo `duckdb`; servidor/UI/cluster são opcionais.
- **Leve:** single-binary, sem runtime externo, UI em `std` (ver ADR-0008 p/ orçamentos).
- **Performance excelente:** hot-path streaming sem alocação por frame, `pread`,
  Goertzel O(n), zone-map pruning antes de descomprimir.
- **Distribuído:** nós com DB local, sharding por sessão, replicação de segmentos
  e fan-out de consultas entre peers (ver ADR-0007; consenso é Fase Cluster-2).

## 2. Visão de camadas

```
┌──────────────────────────────────────────────────────────────┐
│ Clientes: CLI · Python (PyO3) · Arrow Flight SQL · pgwire    │  (Flight/pgwire = Fase 4)
├──────────────────────────────────────────────────────────────┤
│ Consulta/DSP pushdown: SIGNAL_WINDOWS RE_REFERENCE           │
│   BANDPOWER ALIGN_NEAREST · SPLIT BY                         │  neuralsgbd-dsp (+DataFusion Fase 4)
├──────────────────────────────────────────────────────────────┤
│ Catálogo ACID: subjects sessions rigs electrodes             │
│   assessments annotations(versionadas) segments              │  neuralsgbd-catalog (SQLite)
├──────────────────────────────────────────────────────────────┤
│ Storage: WAL checksummed · RingBuffer (hot path)             │
│   Segmentos imutáveis channel-major · Delta+Zstd · zone maps │  neuralsgbd-storage
├──────────────────────────────────────────────────────────────┤
│ Core: Frame/Chunk · ClockSync · QualityStats · erros         │  neuralsgbd-core
└──────────────────────────────────────────────────────────────┘
         Disco: <db>/wal/*.wal  <db>/segments/*.nsg  <db>/catalog.sqlite
```

## 3. Fluxo de escrita (hot path)

```
ADC/feed → Frame{device_ts, ingest_ts, canais×amostras}
        → RingBuffer (memória, closed-loop lê daqui, latência µs–ms)
        → WAL append-only + CRC32 + fsync (durável antes do ACK)
        → a cada ~4 s: flush → segmento imutável (.nsg)
             Delta(i16) → Zstd → CRC32, zone maps pré-computados
        → registro no catálogo (transação SQLite) + manifest
```

Leitura *closed-loop* nunca espera disco: lê do ring buffer. Leitura histórica lê
segmentos, filtrada por zone maps (`clipping_ratio`, `missing`, `flatline`, `rms`).

## 4. Decisões-chave (resumo; detalhes em docs/adr/)

| ADR | Decisão | Alternativa rejeitada (MVP) |
|---|---|---|
| 0001 | Rust, formato próprio `.nsg` | Reescrever sobre Parquet já (perde zone-map/DSP) |
| 0002 | SQLite p/ catálogo | redb/RocksDB (SQL clínico/join longitudinal é requisito) |
| 0003 | Motor antes de DataFusion | Acoplar DataFusion no dia 1 (build/acoplamento) |
| 0004 | Delta+i16 → Zstd | LPC já (benchmark Fase 2), LZ4 (pior razão) |
| 0005 | CRC32 por registro/bloco | checksum só no arquivo (detecta tarde) |

## 5. O que NÃO é MVP (e por quê)

- **Arrow Flight SQL / pgwire**: só sobre API de storage/DSP estável (Fase 4).
- **HNSW cross-subject, io_uring, SIMD**: otimizações após layout+benchmarks (Fases 2–5).
- **EDF/Zarr import**: importadores na Fase 3; MVP ingere sintético/CSV/frames via API.
- **Multi-node/replicação**: escopo é single-binary embedded/servidor local.

## 6. Alvos quantitativos (validação Fase 5)

| Métrica | Cenário | Alvo inicial |
|---|---|---|
| Ingestão | 1.024 ch × 20 kHz × 16b (≈41 MB/s) | ≥100 MB/s raw no WAL (NVMe) |
| Janela deslizante p99 | 4 s × 64 ch do ring buffer | <5 ms |
| Compressão sem perda | EEG sintético+senos | 1.5–3× (Delta+Zstd) |
| Query c/ filtro artefato | 1 h filtrando clipping | pruning mensurável no EXPLAIN (blocos pulados >0) |
| RAM | ingestão contínua | ring buffer bounded, sem crescimento no flush |

## 7. Riscos

| Risco | Mitigação |
|---|---|
| Zstd C dep. quebra build | `zstd` crate com feature bundled; fallback LZ4 documentado |
| Escopo DataFusion engole o projeto | ADR-0003: adaptador tardio, trait `SegmentScan` própria antes |
| Drift de relógio entre dispositivos | `ClockSync` por segmento + `ALIGN_NEAREST` testável |
| Corrupção silenciosa em segmento | CRC32 por bloco + `verify` |
| Premature SIMD/io_uring | layout SoA por canal desde já; medição antes de otimizar |
