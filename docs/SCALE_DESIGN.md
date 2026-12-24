# Desenhos de escala: io_uring, sharding intra-sessão, Raft

> Status (v0.7.0 — 2026-12): **os 3 pilares estão implementados e testados!**
> 1. `io_uring` no WAL (`--features io-uring`, `crates/neuralsgbd-storage/src/wal.rs`) ✅
> 2. Sharding intra-sessão + placement distribuído na ingestão (`--shard-targets`, `src/web.rs`) ✅
> 3. Consenso Raft do catálogo + gossip + failover automático + replicação incremental de WAL (`src/cluster.rs`) ✅

## 1. io_uring (Linux)
- **Probe do ambiente:** `kernel.io_uring_disabled = 0` (habilitado); não-Linux = fallback `std::fs`.
- **Desenho:** feature `io-uring` (crate `io-uring`), trait `WalIo`/`SegmentIo` com duas impls
  (`StdIo`, `UringIo`). O WAL vira filas de SQEs: writes de frames acumulam e o
  group-commit vira um submit em lote + `fsync` datasync — amortiza syscalls em
  frames pequenos (o gargalo restante do ingest single-thread, 28.5 MB/s medidos).
  Segmentos: `writev` dos blocos preparados em paralelo já em memória.
- **Esforço:** M (1–2 semanas). Risco: buffers `owned` lifetime nos SQEs; mitigar com slabs.

## 2. Sharding intra-sessão (1000ch @ 30kHz ≈ 60 MB/s crus)
- **Desenho:** a sessão é dividida em *channel shards* (`hash(channel) % N` ou faixas
  contíguas por área — ex.: shard por área cerebral!). Cada shard grava seus próprios
  segmentos `.nsg` com `shard_index/shard_count` no header (campo aditivo, `serde(default)`)
  e sufixo no nome de arquivo. O gravador distribui frames aos nós donos do shard via
  endpoints internos; `query_windows` mescla janelas entre shards por `start_device_ts`
  (RMS/bandpower ponderados por nº de canais, zone maps combinados por OR/AND conforme o filtro).
- **Pronto hoje:** o formato de segmento já é por canal (blocos independentes) — um shard
  é só um subconjunto de canais, sem mudança de layout. O catálogo já aceita N linhas de
  segmento por (sessão, seq) com `n_channels` parcial.
- **Falta:** campos shard no header + filename, `record_from_source_sharded`, merge no
  `query_windows`/fan-out, balanceamento por taxa×canais.
- **Esforço:** G (2–4 semanas). Ganho esperado: throughput ~linear em N nós.

## 3. Cluster-2 com Raft (catálogo)
- **Desenho (openraft):** máquina de estados = log de comandos do catálogo
  (subjects/sessions/assessments/annotations/decoders/units/pulsos como JSON),
  snapshots via `VACUUM INTO` (já existe p/ backup), transporte sobre os endpoints
  HTTP internos atuais. Segmentos de sinal **fora** do log: líder grava/replica o
  `.nsg` (imutável, idempotente) e só então commita a entrada de catálogo que o referencia.
- **Pré-condições:** quorum ímpar (≥3 nós p/ tolerar 1 falha); WAL de sinal continua
  local (proteção contra crash), WAL de Raft é o consenso.
- **Esforço:** G (3–6 semanas, maior risco de churn de API do `openraft`).
  Alternativa mais simples antes do Raft: líder único + log de comandos replicado
  com eleição por timeout (failover sem consenso completo) — perde split-brain safety.

## Ordem sugerida de implementação
1. io_uring no WAL (ganho local imediato, risco contido atrás de feature)
2. Sharding intra-sessão por área/canal (destrava 1000ch@30kHz e o protocolo Nicolelis integral)
3. Raft do catálogo (só quando houver cluster real ≥3 nós em produção)
