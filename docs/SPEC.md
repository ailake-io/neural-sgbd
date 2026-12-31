# Especificação de formato — WAL e Segmento `.nsg` (v1 / MVP)

## 1. WAL (`<db>/wal/<session_id>.wal`) — append-only

```
Registro repetido:
  magic      u32 LE  = 0x4C41574E ("NWAL")
  payload_len u32 LE
  crc32      u32 LE  CRC-32 IEEE do payload
  payload:
    version  u8 = 1
    seq      u64 LE            (seq por sessão, monotônico)
    device_ts_ns i64 LE
    ingest_ts_ns i64 LE
    n_channels u16 LE
    n_samples  u16 LE          (amostras por canal neste frame)
    samples    i16 LE × n_channels × n_samples, channel-major
               ([canal][amostra])
```

Invariantes:
- Escrita parcial/crash → último registro com CRC inválido ou truncado é descartado;
  `recover` trunca o arquivo no último offset válido (nunca adivinha).
- `fsync` do arquivo (e do diretório na criação) antes do ACK de ingestão quando
  `durability = Full`; `wal_sync = Periodic` é opção futura.

Frame típico de ingestão: 256 amostras. A 20 kHz, 1024 ch → 80 frames/s ≈ 41 MB/s.

## 2. Segmento (`<db>/segments/<session_id>_<seq:06>_<start_device_ts>.nsg`)

Imutável após flush. Flush a cada **4 s** de amostras (configurável) ou `flush()` explícito.

```
magic "NSG1" (4B)
header_len u32 LE
header JSON (UTF-8): { version, session_id, seq, start_device_ts_ns,
  end_device_ts_ns, start_ingest_ts_ns, n_channels, channel_names[],
  sample_rate_hz, n_samples_per_channel, clock:{offset_ns, drift_ppm,...},
  created_at_unix }
blocos (um por canal, channel-major):
  channel_idx u16 LE
  n_samples   u32 LE
  raw_len     u32 LE   (= n_samples*2, antes de compressão, pós-delta)
  comp_len    u32 LE
  crc32       u32 LE   do payload *descomprimido* (pós-delta)
  stats: rms f32, peak_to_peak i32, clipping_ratio f32,
         flatline u8, line_noise_50_hz f32, line_noise_60_hz f32,
         bandpower[5] f32  (delta theta alpha beta gamma, Hz²)
  payload: Zstd( Delta(i16) )   Δ[i]=x[i]-x[i-1], Δ[0]=x[0]
```

Zona de pruning: o leitor inspeciona `stats` **antes** de descomprimir. Filtros de
query (`clipping_ratio < ε`, `missing=0`, `flatline=false`) pulam o bloco inteiro.
`missing` é derivado: canal ausente no segmento ⇒ bloco não existe (bitmap no header
futuro; MVP: ausência na lista de blocos).

Compressão: Delta preserva exatidão (sem perda), Zstd nível adaptativo
(≥4 MiB → 1 p/ vazão; senão 3). Razão medida: 1.6× no EEG real (eegmmidb),
1.46× no sintético do bench. LPC é experimento da Fase 2. Flush paralelo:
stats+Delta+Zstd por canal em threads, escrita sequencial ordenada.

## 3. Relógio duplo (`ClockSync`)

```text
ingest(ts_device) = anchor_ingest_ns + (ts_device − anchor_device_ns) × (1 + drift_ppm×1e−6)
```

`drift_ppm` estimado por segmento (regressão device×ingest dos frames), guardado no
header. Fora do intervalo do segmento, extrapolação linear é marcada como estimada.

## 4. Catálogo (SQLite, `catalog.sqlite`)

```sql
subjects(subject_id PK, label, protocol, created_at)
sensor_rigs(rig_id PK, name, metadata_json)
electrodes(rig_id, channel_name, x_m, y_m, z_m, ref_original, PK(rig_id,channel_name))
sessions(session_id PK, subject_id FK, rig_id FK, protocol, started_at,
         sample_rate_hz, clock_json)
assessments(assessment_id PK, subject_id FK, scale, score REAL, assessed_at, metadata_json)
    -- escalas: WISCI, ASIA, Fugl-Meyer, tDCS...
annotations(annotation_id PK, session_id FK, device_ts_ns, ingest_ts_ns,
            kind, payload_json, version, supersedes_id, created_at)
    -- append-only versionada: corrigir = nova linha version+1 supersedes=anterior.
    -- NUNCA UPDATE/DELETE (trigger RAISE(ABORT) protege o bruto relacional).
segments(segment_id PK, session_id FK, path, seq, start_device_ts_ns,
         end_device_ts_ns, n_channels, n_samples, bytes_raw, bytes_compressed,
         header_json)
```

## 5. DSP — equivalência à consulta-alvo da proposta

| NeuroSQL (proposta) | Implementação MVP |
|---|---|
| `SIGNAL_WINDOWS(t, 4s, 1s)` | `signal_windows(chunk, dur, step)` — janelas deslizantes sobre canal-major |
| `RE_REFERENCE(ch,'CAR',exclude)` | `dsp::re_reference_car` (exclui EOG/etc. da média) |
| `BANDPOWER(ch,8,12)` | FFT radix-2 (Hann) + soma debins na faixa; sketches 5 bandas no header |
| `w.quality.clipping_ratio < 0.01` | zone map por bloco + filtro em `query-windows` |
| `ALIGN_NEAREST(emg, 250Hz)` | Fase 3 (multi-taxa; precisa ClockSync de 2 streams) |
| `SPLIT BY subject RATIO SEED` | utilitário determinístico no catálogo (Fase 3/4) |

## 6. Versionamento e Congelamento SemVer 1.x (v1.0.0 GA)

A partir da **`v1.0.0`**, todos os formatos em disco abaixo são **congelados** sob garantia
de compatibilidade retroativa para toda a série **`1.x`**:

| Formato | Magic | Versão | Garantia 1.x |
|---|---|---|---|
| Segmento contínuo `.nsg` | `NSG1` + footer opcional `NIDX` | `version: 1` | Leitura garantida em qualquer `1.x`; novos campos no header JSON sempre aditivos com `#[serde(default)]`; codecs: `delta-zstd`, `dod-zstd`, `lpc2-zstd`, `delta-lz4`, `auto`. |
| Segmento de spikes/snippets `.nse` | `NSE1` | `version: 1` | Blocos esparsos por canal (Delta(i64) timestamps + snippets `i16` + Zstd + CRC32). |
| Segmento de estimulação `.nss` | `NSS1` | `version: 1` | Padrões bifásicos Blindsight/ICMS + zone map eletroquímico Shannon `k ≤ 1.85` + CRC32. |
| Container portátil `.nsdb` | `NSDB1` | `version: 1` | Arquivo único (`catalog.sqlite` + `wal/` + `segments/` + `indices/`) com Zstd adaptativo + CRC32 por entrada + bloqueio de path traversal. |
| WAL durável `.wal` | `NSDB` | `version: 1` | Frames append-only com CRC32; recuperação determinística por truncamento de cauda corrupta. |
| Catálogo SQLite `catalog.sqlite` | `PRAGMA user_version = 5` | `5` | Migrações futuras estritamente aditivas; tabelas clínicas (`annotations`, `phosphene_map`, `audit_log`) imutáveis via triggers SQLite. |

Mudanças incompatíveis de layout exigem major bump (`v2.0.0` / `version: 2`) com leitor dual v1/v2.
Nunca reescrever segmento existente para migrar formato: converter = gravar novo segmento.
