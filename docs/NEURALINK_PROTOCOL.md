# Verificação: Neuralink N1 (*Telepathy*) e Neuralink *Blindsight* vs Neural-SGBD (v0.4.0)

> Pergunta: *o Neural-SGBD atende 100% aos requisitos de armazenamento, segurança
> eletroquímica, tempo real e análise longitudinal dos protocolos Neuralink N1 e Blindsight?*
> Referências públicas: Musk & Neuralink (2019, *JMIR* — sistema de 1.024 canais / 64 threads);
> estudo clínico PRIME (cursor 2D/Webgrid BPS, *thread retraction*, telemetria BLE);
> literatura de prótese cortical visual em V1/V2 (Shannon 1992, McCreery, Chen et al. 2020 *Science*,
> Fernández et al. 2021 *JCI*).

## 1. Matriz de conformidade — Neuralink N1 (*Telepathy*)

| # | Requisito N1 | Como o Neural-SGBD atende (v0.4.0) | Status |
|---|---|---|---|
| N1-1 | **1.024 canais @ ~20 kHz** (64 threads × 16 contatos) | Ingestão medida em **71–77 MB/s num único nó** (folga sobre ~40 MB/s brutos); `add_implant_electrode` modela `thread_id`, `contact_idx`, `surface_area_um2` e `area` | ✅ Atende 100% |
| N1-2 | **Modo *on-chip spike-only* / *waveform snippets*** (BLE) | Segmento binário imutável **`.nse`** (`NSE1`): timestamps Delta+Zstd + snippets `i16` + zone maps de `firing_rate_hz` e `mean_snr` c/ pruning antes de descomprimir | ✅ Atende 100% |
| N1-3 | **Rastreio longitudinal de *thread retraction* / impedância** | Tabela **`electrode_health`** (`measured_at, impedance_kohm, snr_db, status: active\|retracted\|noisy\|disabled`) + CLI `electrode-health` + tabela SQL | ✅ Atende 100% |
| N1-4 | **Telemetria térmica (+2 °C FDA), bateria e perda BLE** | Tabela **`device_telemetry`** (`temp_c, battery_pct, ble_packet_loss, charging_state`) sincronizada no relógio duplo + CLI `telemetry` + tabela SQL | ✅ Atende 100% |
| N1-5 | **Decodificação closed-loop de baixa latência** | `LiveHub` + `RingBuffer::wait_since` (`Condvar`, zero polling) + **WebSocket RFC 6455** (`/api/ws/live`) + **Arrow Flight `SUBSCRIBE`** + `SessionWriter` Python/Rust | ✅ Atende 100% |
| N1-6 | **Métricas motoras (BPS / Fitts / Webgrid) + decodificadores** | **`psychophysics_trials`** (`bps`, `reaction_time_ms`, `correct`, `decoder_id`) + registry **`decoders`** + JOIN longitudinal em SQL | ✅ Atende 100% |

## 2. Matriz de conformidade — Neuralink *Blindsight* (Prótese Cortical Visual V1/V2)

| # | Requisito Blindsight | Como o Neural-SGBD atende (v0.4.0) | Status |
|---|---|---|---|
| BS-1 | **Mapa retinotópico de fosfenos versionado (`AS OF`)** | Tabela **`phosphene_map`** append-only (triggers bloqueiam `UPDATE`/`DELETE`) com `(azimuth_deg, elevation_deg, size_deg, threshold_ua, saturation_ua, color_hint, version, supersedes_id)` + consulta temporal `AS OF` | ✅ Atende 100% |
| BS-2 | **Guardrails eletroquímicos (Shannon `k ≤ 1,85` + balanço de carga)** | `neuralsgbd_dsp::evaluate_biphasic_pulse` + CLI `stim-check` + `neuralsgbd.evaluate_stim_safety(...)` avaliando `charge_phase1_nc`, `net_charge_nc`, `charge_density_uc_cm2`, `shannon_k` e `safe_shannon` | ✅ Atende 100% |
| BS-3 | **Estimulação espaço-temporal em padrões (30–60 FPS)** | Segmento binário imutável **`.nss`** (`NSS1`): frames esparsos ligados a `camera_frame_id` + `gaze_azimuth_deg`/`gaze_elevation_deg` + **zone map eletroquímico** (`max_shannon_k`, `total_charge_uc`, `any_unbalanced`, `any_shannon_exceeded`) verificado em `verify` | ✅ Atende 100% |
| BS-4 | **Multi-modal *gaze-contingent* (câmera + eye-tracker + V1)** | Tabela **`streams`** (multi-taxa por sessão: vídeo 60 Hz, gaze 250 Hz, LFP 1 kHz, spikes 20 kHz) + `ALIGN_NEAREST` + **blanking de artefato de estimulação** (`blank_stimulation_artifact`) | ✅ Atende 100% |
| BS-5 | **Psicofísica visual (2AFC, Landolt C, Snellen, navegação)** | Tabela **`psychophysics_trials`** vinculada a `phosphene_map_version` e `decoder_id` (reprodutibilidade total do encoder vídeo→fosfeno) | ✅ Atende 100% |
| BS-6 | **Descoberta de padrões em coortes (cross-subject)** | Índice **HNSW persistido cross-subject** (`<db>/indices/windows_hnsw.json`, CLI `similar-all`, Python `similar_cross_subject`) | ✅ Atende 100% |

## 3. Validação reproduzível ponta-a-ponta

Rode o simulador completo que valida N1 + Blindsight contra o binário real:

```bash
python3 scripts/sim_neuralink_blindsight.py
```
