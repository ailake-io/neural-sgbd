//! Camada de serviço compartilhada por CLI e UI web.
//! Toda regra (ingestão sintética, janelas com pruning, visualização de sinal)
//! mora aqui uma única vez.

use anyhow::{Context, Result};
use neuralsgbd_catalog::{Catalog, SegmentRow, SessionRow};
use neuralsgbd_core::{
    default_channel_names, quantize_channel_f32, ChannelStats, ClockSync, Frame, SignalChunk,
};
use neuralsgbd_dsp::{
    channel_stats, re_reference_car, signal_window_starts, synthetic_channel, window_channel_stats,
    window_channel_stats_f32,
};
use neuralsgbd_storage::{
    read_wal, recover_wal, write_segment, write_segment_with_codec, BlockCodec, LiveHub, RingBuffer,
    SegmentReader,
};
use serde::Serialize;
use std::collections::HashMap;
use std::path::{Path, PathBuf};

pub fn wal_dir(db: &Path) -> PathBuf { db.join("wal") }
pub fn seg_dir(db: &Path) -> PathBuf { db.join("segments") }

/// Resolve caminho de segmento gravado no catálogo (relativo a `db` ou absoluto).
pub fn resolve_segment_path(db: &Path, stored: &str) -> PathBuf {
    let p = Path::new(stored);
    if p.is_absolute() { p.to_path_buf() } else { db.join(p) }
}

fn channel_names_for(n: usize) -> Vec<String> {
    if n > 4 {
        let mut names = default_channel_names(n - 2);
        names.push("EOG1".into());
        names.push("EOG2".into());
        names
    } else {
        default_channel_names(n)
    }
}

// ---------------- ingestão sintética ----------------

#[derive(Debug, Clone)]
pub struct IngestOpts {
    pub session_id: String,
    pub subject_id: String,
    pub protocol: String,
    pub channels: usize,
    pub sample_rate_hz: usize,
    pub seconds: usize,
    pub frame_samples: usize,
    pub flush_seconds: usize,
    pub seed: u64,
    pub sync_wal: bool,
    /// Group-commit: fsync a cada N frames (ADR-0008). 1 = fsync/frame.
    pub wal_sync_every_frames: usize,
    /// Shards intra-sessão por canais (1 = sem sharding).
    pub shard_count: usize,
    /// WAL via io_uring quando disponível (feature `io-uring`).
    pub io_uring: bool,
    pub amplitude: f64,
    /// Codec lossless por bloco (`delta-zstd`, `dod-zstd`, `lpc2-zstd`, `delta-lz4`, `auto`).
    pub codec: BlockCodec,
}

impl Default for IngestOpts {
    fn default() -> Self {
        Self {
            session_id: "sess-demo-001".into(),
            subject_id: "S01".into(),
            protocol: "MI_FES_STROKE".into(),
            channels: 64,
            sample_rate_hz: 1000,
            seconds: 10,
            frame_samples: 256,
            flush_seconds: 4,
            seed: 42,
            sync_wal: true,
            wal_sync_every_frames: 1,
            shard_count: 1,
            io_uring: false,
            amplitude: 8000.0,
            codec: BlockCodec::DeltaZstd,
        }
    }
}

#[derive(Debug, Serialize)]
pub struct SegmentReport {
    pub seq: u64,
    pub file_name: String,
    pub samples_per_channel: usize,
    pub bytes_raw: usize,
    pub bytes_compressed: usize,
    pub compression_ratio: f64,
}

#[derive(Debug, Serialize)]
pub struct IngestReport {
    pub session_id: String,
    pub subject_id: String,
    pub channels: usize,
    pub sample_rate_hz: usize,
    pub seconds: usize,
    pub frames: u64,
    pub samples_per_channel: usize,
    pub raw_bytes: usize,
    pub wal_bytes: u64,
    pub elapsed_ms: u128,
    pub throughput_mb_s: f64,
    pub clock_drift_ppm: f64,
    pub segments: Vec<SegmentReport>,
}

pub fn ingest_synthetic(db: &Path, opts: &IngestOpts) -> Result<IngestReport> {
    let t0 = std::time::Instant::now();
    std::fs::create_dir_all(wal_dir(db)).context("criar wal/")?;
    std::fs::create_dir_all(seg_dir(db)).context("criar segments/")?;
    let catalog = Catalog::open(db).context("abrir catálogo")?;
    let names = channel_names_for(opts.channels);
    let rig_id = format!("rig-{}ch", opts.channels);
    catalog.upsert_subject(&opts.subject_id, &opts.subject_id, &opts.protocol)?;
    catalog.upsert_rig(&rig_id, &format!("Sintético {} canais", opts.channels), "{}")?;
    let electrodes: Vec<(&str, f64, f64, f64, &str)> = names
        .iter()
        .enumerate()
        .map(|(i, name)| {
            let ang = 2.0 * std::f64::consts::PI * i as f64 / opts.channels.max(1) as f64;
            (name.as_str(), 0.09 * ang.cos(), 0.09 * ang.sin(), 0.05, "synthetic-ref")
        })
        .collect();
    catalog.add_electrodes_batch(&rig_id, &electrodes)?;
    let clock_pairs_hint = ClockSync::new(0, 5_000_000).with_drift_ppm(120.0);
    catalog.create_session(&SessionRow {
        session_id: opts.session_id.clone(),
        subject_id: opts.subject_id.clone(),
        rig_id: rig_id.clone(),
        protocol: opts.protocol.clone(),
        started_at: String::new(),
        sample_rate_hz: opts.sample_rate_hz as f64,
    }, &serde_json::to_string(&clock_pairs_hint)?)?;

    let total = opts.sample_rate_hz * opts.seconds;
    let channels_data: Vec<Vec<i16>> = (0..opts.channels)
        .map(|c| synthetic_channel(total, opts.sample_rate_hz as f64, c, opts.amplitude, opts.seed))
        .collect();

    let wal_path = wal_dir(db).join(format!("{}.wal", opts.session_id));
    let sync_every = if opts.sync_wal { opts.wal_sync_every_frames.max(1) } else { 0 };
    let mut wal = neuralsgbd_storage::AnyWalWriter::open(&wal_path, sync_every, opts.io_uring).context("abrir WAL")?;
    let ring_capacity = ((opts.sample_rate_hz * 60) / opts.frame_samples.max(1)).max(64);
    let ring = RingBuffer::new(ring_capacity);
    let mut clock_pairs: Vec<(i64, i64)> = Vec::new();
    let mut seq = 0u64;
    let mut start = 0usize;
    while start < total {
        let ns = opts.frame_samples.min(total - start);
        // frame channel-major a partir dos canais completos
        let mut data = Vec::with_capacity(opts.channels * ns);
        for c in 0..opts.channels {
            data.extend_from_slice(&channels_data[c][start..start + ns]);
        }
        let device_ts = (start as f64 * 1e9 / opts.sample_rate_hz as f64) as i64;
        let ingest_ts = clock_pairs_hint.device_to_ingest(device_ts);
        clock_pairs.push((device_ts, ingest_ts));
        let frame = Frame::new(seq, device_ts, ingest_ts, opts.channels as u16, ns as u16, data)
            .context("frame sintético")?;
        wal.append(&frame).context("WAL append")?;
        ring.push(frame);
        seq += 1;
        start += ns;
    }
    wal.sync().context("WAL sync")?;
    let wal_bytes = wal.bytes_written();
    drop(wal);

    let clock = ClockSync::estimate(&clock_pairs)
        .unwrap_or(clock_pairs_hint);
    // flush em segmentos de `flush_seconds`
    let flush_samples = (opts.sample_rate_hz * opts.flush_seconds).max(1);
    let mut reports = Vec::new();
    let mut seg_seq = 0u64;
    let mut off = 0usize;
    let shard_count = opts.shard_count.max(1).min(opts.channels.max(1));
    while off < total {
        let len = flush_samples.min(total - off);
        let dt = 1e9 / opts.sample_rate_hz as f64;
        // Fatia os canais em `shard_count` grupos contíguos (sharding intra-sessão):
        // cada shard vira seu próprio segmento com o mesmo seq temporal.
        let per_shard = (opts.channels + shard_count - 1) / shard_count;
        for shard in 0..shard_count {
            let c_start = shard * per_shard;
            if c_start >= opts.channels {
                break;
            }
            let c_end = ((shard + 1) * per_shard).min(opts.channels);
            let mut data = Vec::with_capacity((c_end - c_start) * len);
            for c in c_start..c_end {
                data.extend_from_slice(&channels_data[c][off..off + len]);
            }
            let chunk = SignalChunk {
                session_id: opts.session_id.clone(),
                channel_names: names[c_start..c_end].to_vec(),
                missing_channels: Vec::new(),
                channel_scales: Vec::new(),
                channel_offsets: Vec::new(),
                shard_index: shard as u32,
                shard_count: shard_count as u32,
                sample_rate_hz: opts.sample_rate_hz as f64,
                start_device_ts_ns: (off as f64 * dt) as i64,
                start_ingest_ts_ns: clock.device_to_ingest((off as f64 * dt) as i64),
                end_device_ts_ns: ((off + len) as f64 * dt) as i64,
                data,
            };
            let file_name = if shard_count > 1 {
                format!("{}_{:06}_shard{}_{}.nsg", opts.session_id, seg_seq, shard, chunk.start_device_ts_ns)
            } else {
                format!("{}_{:06}_{}.nsg", opts.session_id, seg_seq, chunk.start_device_ts_ns)
            };
            let rel = format!("segments/{file_name}");
            let info = write_segment_with_codec(seg_dir(db).join(&file_name), seg_seq, &chunk, clock, opts.codec)
                .with_context(|| format!("escrever segmento {file_name}"))?;
            catalog.record_segment(
                &format!("seg-{}-{seg_seq}-shard{shard}", opts.session_id), &opts.session_id, &rel, seg_seq,
                chunk.start_device_ts_ns, chunk.end_device_ts_ns, c_end - c_start, len,
                info.bytes_raw, info.bytes_compressed, &serde_json::to_string(&info.header)?,
            )?;
            reports.push(SegmentReport {
                seq: seg_seq,
                file_name,
                samples_per_channel: len,
                bytes_raw: info.bytes_raw,
                bytes_compressed: info.bytes_compressed,
                compression_ratio: info.compression_ratio(),
            });
        }
        seg_seq += 1;
        off += len;
    }

    let elapsed = t0.elapsed();
    let raw_bytes = opts.channels * total * 2;
    Ok(IngestReport {
        session_id: opts.session_id.clone(),
        subject_id: opts.subject_id.clone(),
        channels: opts.channels,
        sample_rate_hz: opts.sample_rate_hz,
        seconds: opts.seconds,
        frames: seq,
        samples_per_channel: total,
        raw_bytes,
        wal_bytes,
        elapsed_ms: elapsed.as_millis(),
        throughput_mb_s: raw_bytes as f64 / elapsed.as_secs_f64() / 1e6,
        clock_drift_ppm: clock.drift_ppm,
        segments: reports,
    })
}

#[derive(Debug, Serialize)]
pub struct EdfImportReport {
    pub session_id: String,
    pub subject_id: String,
    pub source_file: String,
    pub patient_id: String,
    pub recording_start: String,
    pub channels: usize,
    pub sample_rate_hz: f64,
    pub seconds: f64,
    pub frames: u64,
    pub annotations_imported: usize,
    pub segments: Vec<SegmentReport>,
    pub elapsed_ms: u128,
}

/// Importa um EDF/EDF+ (ex.: PhysioNet eegmmidb) pelo mesmo caminho durável
/// do sintético: WAL (frames = registros EDF) → segmentos → catálogo,
/// com os TALs (`T1/T2` em motor imagery) como anotações append-only.
pub fn import_edf(
    db: &Path,
    file: &Path,
    session_id: &str,
    subject_id: &str,
    protocol: &str,
    flush_seconds: usize,
) -> Result<EdfImportReport> {
    use neuralsgbd_storage::read_edf;
    let t0 = std::time::Instant::now();
    let edf = read_edf(file).with_context(|| format!("ler EDF {}", file.display()))?;
    std::fs::create_dir_all(wal_dir(db))?;
    std::fs::create_dir_all(seg_dir(db))?;
    let catalog = Catalog::open(db).context("abrir catálogo")?;
    let nch = edf.channel_names.len();
    let rate = edf.sample_rate_hz;
    let total = edf.n_samples_per_channel;
    let rig_id = format!("edf-{}ch", nch);
    catalog.upsert_subject(subject_id, subject_id, protocol)?;
    catalog.upsert_rig(&rig_id, &format!("EDF {}ch", nch), "{}")?;
    let electrodes: Vec<(&str, f64, f64, f64, &str)> = edf
        .channel_names
        .iter()
        .map(|name| (name.as_str(), 0.0, 0.0, 0.0, "edf-original"))
        .collect();
    catalog.add_electrodes_batch(&rig_id, &electrodes)?;
    let clock = ClockSync::new(0, 5_000_000);
    catalog.create_session(&SessionRow {
        session_id: session_id.to_string(),
        subject_id: subject_id.to_string(),
        rig_id,
        protocol: protocol.to_string(),
        started_at: edf.start_datetime.clone(),
        sample_rate_hz: rate,
    }, &serde_json::to_string(&clock)?)?;

    let chan = |c: usize| -> &[i16] { &edf.data[c * total..(c + 1) * total] };
    let frame_samples = ((rate * edf.record_duration_s) as usize).clamp(1, u16::MAX as usize);
    let wal_path = wal_dir(db).join(format!("{session_id}.wal"));
    let mut wal = neuralsgbd_storage::AnyWalWriter::open(&wal_path, 16, false).context("abrir WAL")?;
    let mut seq = 0u64;
    let mut start = 0usize;
    while start < total {
        let ns = frame_samples.min(total - start);
        let mut data = Vec::with_capacity(nch * ns);
        for c in 0..nch {
            data.extend_from_slice(&chan(c)[start..start + ns]);
        }
        let device_ts = (start as f64 * 1e9 / rate) as i64;
        let frame = Frame::new(seq, device_ts, clock.device_to_ingest(device_ts),
            nch as u16, ns as u16, data).context("frame EDF")?;
        wal.append(&frame)?;
        seq += 1;
        start += ns;
    }
    wal.sync()?;
    drop(wal);

    let flush_samples = ((rate * flush_seconds as f64) as usize).max(1);
    let mut reports = Vec::new();
    let mut seg_seq = 0u64;
    let mut off = 0usize;
    while off < total {
        let len = flush_samples.min(total - off);
        let mut data = Vec::with_capacity(nch * len);
        for c in 0..nch {
            data.extend_from_slice(&chan(c)[off..off + len]);
        }
        let dt = 1e9 / rate;
        let chunk = SignalChunk {
            session_id: session_id.to_string(),
            channel_names: edf.channel_names.clone(),
            missing_channels: Vec::new(),
            channel_scales: Vec::new(),
            channel_offsets: Vec::new(),
            shard_index: 0,
            shard_count: 1,
            sample_rate_hz: rate,
            start_device_ts_ns: (off as f64 * dt) as i64,
            start_ingest_ts_ns: clock.device_to_ingest((off as f64 * dt) as i64),
            end_device_ts_ns: ((off + len) as f64 * dt) as i64,
            data,
        };
        let file_name = format!("{}_{:06}_{}.nsg", session_id, seg_seq, chunk.start_device_ts_ns);
        let rel = format!("segments/{file_name}");
        let info = write_segment(seg_dir(db).join(&file_name), seg_seq, &chunk, clock)?;
        catalog.record_segment(
            &format!("seg-{session_id}-{seg_seq}"), session_id, &rel, seg_seq,
            chunk.start_device_ts_ns, chunk.end_device_ts_ns, nch, len,
            info.bytes_raw, info.bytes_compressed, &serde_json::to_string(&info.header)?,
        )?;
        reports.push(SegmentReport {
            seq: seg_seq, file_name, samples_per_channel: len,
            bytes_raw: info.bytes_raw, bytes_compressed: info.bytes_compressed,
            compression_ratio: info.compression_ratio(),
        });
        seg_seq += 1;
        off += len;
    }
    // TALs → anotações append-only em transação única (device_ts relativo ao início da sessão)
    let src_name = file.file_name().unwrap_or_default().to_string_lossy().into_owned();
    let anns_batch: Vec<neuralsgbd_catalog::Annotation> = edf
        .annotations
        .iter()
        .enumerate()
        .map(|(ann, (onset_s, label))| {
            let ts = (onset_s * 1e9) as i64;
            neuralsgbd_catalog::Annotation {
                annotation_id: format!("edf-{session_id}-{ann}"),
                session_id: session_id.to_string(),
                device_ts_ns: ts,
                ingest_ts_ns: clock.device_to_ingest(ts),
                kind: "edf_tal".into(),
                payload_json: serde_json::json!({"label": label, "source": &src_name}).to_string(),
                version: 0,
                supersedes_id: None,
            }
        })
        .collect();
    let ann = catalog.add_annotations_batch(&anns_batch)?;
    Ok(EdfImportReport {
        session_id: session_id.to_string(),
        subject_id: subject_id.to_string(),
        source_file: file.display().to_string(),
        patient_id: edf.patient_id.clone(),
        recording_start: edf.start_datetime.clone(),
        channels: nch,
        sample_rate_hz: rate,
        seconds: total as f64 / rate,
        frames: seq,
        annotations_imported: ann,
        segments: reports,
        elapsed_ms: t0.elapsed().as_millis(),
    })
}

#[derive(Debug, Serialize)]
pub struct RecordReport {
    pub session_id: String,
    pub subject_id: String,
    pub device: String,
    pub channels: usize,
    pub channel_names: Vec<String>,
    pub sample_rate_hz: f64,
    pub frames: u64,
    pub samples_per_channel: u64,
    pub seconds: f64,
    pub wal_bytes: u64,
    pub ring_dropped_frames: u64,
    pub segments: Vec<SegmentReport>,
    pub elapsed_ms: u128,
}

fn unix_now_ns() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as i64)
        .unwrap_or(0)
}

/// Gravador contínuo: consome frames de qualquer [`neuralsgbd_connectors::NeuroSource`]
/// (OpenBCI, CSV, sintético…) para o caminho durável WAL→ring→segmentos.
/// `max_seconds` limita a gravação (0 = até o fim/limite da fonte).
#[allow(unused_assignments)] // atribuições do macro flush_segment! no fim do loop
pub fn record_from_source(
    db: &Path,
    session_id: &str,
    subject_id: &str,
    protocol: &str,
    source: &mut dyn neuralsgbd_connectors::NeuroSource,
    flush_seconds: usize,
    max_seconds: f64,
    use_io_uring: bool,
) -> Result<RecordReport> {
    let t0 = std::time::Instant::now();
    std::fs::create_dir_all(wal_dir(db))?;
    std::fs::create_dir_all(seg_dir(db))?;
    let catalog = Catalog::open(db).context("abrir catálogo")?;
    let names = source.channel_names();
    let nch = names.len();
    let rate = source.sample_rate_hz();
    let info = source.device_info();
    let rig_id = format!("dev-{}", info.id);
    catalog.upsert_subject(subject_id, subject_id, protocol)?;
    catalog.upsert_rig(&rig_id, info.name, &serde_json::json!({"connection": info.connection}).to_string())?;
    let electrodes: Vec<(&str, f64, f64, f64, &str)> = names
        .iter()
        .map(|name| (name.as_str(), 0.0, 0.0, 0.0, "device-original"))
        .collect();
    catalog.add_electrodes_batch(&rig_id, &electrodes)?;
    let anchor_ingest = unix_now_ns();
    let clock_hint = ClockSync::new(0, anchor_ingest);
    catalog.create_session(&SessionRow {
        session_id: session_id.to_string(),
        subject_id: subject_id.to_string(),
        rig_id,
        protocol: protocol.to_string(),
        started_at: String::new(),
        sample_rate_hz: rate,
    }, &serde_json::to_string(&clock_hint)?)?;

    let wal_path = wal_dir(db).join(format!("{session_id}.wal"));
    let mut wal = neuralsgbd_storage::AnyWalWriter::open(&wal_path, 16, use_io_uring).context("abrir WAL")?;
    let ring = LiveHub::global().ring_for(session_id);
    let flush_samples = ((rate * flush_seconds as f64) as usize).max(1);

    let mut seg_reports: Vec<SegmentReport> = Vec::new();
    let mut seg_seq = 0u64;
    let mut seg_data: Vec<Vec<i16>> = vec![Vec::new(); nch];
    let mut seg_pairs: Vec<(i64, i64)> = Vec::new();
    let mut seg_start_device: Option<i64> = None;
    let mut seg_start_ingest: Option<i64> = None;
    let mut total_samples: u64 = 0;
    let mut frames: u64 = 0;
    let max_samples = if max_seconds > 0.0 { (rate * max_seconds) as u64 } else { u64::MAX };

    macro_rules! flush_segment {
        () => {{
            let len = seg_data[0].len();
            if len > 0 && nch > 0 {
                let clock = ClockSync::estimate(&seg_pairs).unwrap_or(ClockSync::new(
                    seg_pairs.first().map(|p| p.0).unwrap_or(0),
                    seg_pairs.first().map(|p| p.1).unwrap_or(anchor_ingest),
                ));
                let start_dev = seg_start_device.unwrap_or(0);
                let chunk = SignalChunk {
                    session_id: session_id.to_string(),
                    channel_names: names.clone(),
                    missing_channels: Vec::new(),
                    channel_scales: Vec::new(),
                    channel_offsets: Vec::new(),
                    shard_index: 0,
            shard_count: 1,
                    sample_rate_hz: rate,
                    start_device_ts_ns: start_dev,
                    start_ingest_ts_ns: seg_start_ingest.unwrap_or(anchor_ingest),
                    end_device_ts_ns: start_dev + (len as f64 * 1e9 / rate) as i64,
                    data: seg_data.iter().flat_map(|c| c.iter().cloned()).collect(),
                };
                let file_name = format!("{}_{:06}_{}.nsg", session_id, seg_seq, start_dev);
                let rel = format!("segments/{file_name}");
                let sinfo = write_segment(seg_dir(db).join(&file_name), seg_seq, &chunk, clock)?;
                catalog.record_segment(
                    &format!("seg-{session_id}-{seg_seq}"), session_id, &rel, seg_seq,
                    chunk.start_device_ts_ns, chunk.end_device_ts_ns, nch, len,
                    sinfo.bytes_raw, sinfo.bytes_compressed,
                    &serde_json::to_string(&sinfo.header)?,
                )?;
                seg_reports.push(SegmentReport {
                    seq: seg_seq, file_name, samples_per_channel: len,
                    bytes_raw: sinfo.bytes_raw, bytes_compressed: sinfo.bytes_compressed,
                    compression_ratio: sinfo.compression_ratio(),
                });
                seg_seq += 1;
            }
            seg_data = vec![Vec::new(); nch];
            seg_pairs.clear();
            seg_start_device = None;
            seg_start_ingest = None;
        }};
    }

    loop {
        if total_samples >= max_samples {
            break;
        }
        let Some(frame) = source.next_frame().context("ler frame da fonte")? else {
            break;
        };
        if frame.n_channels as usize != nch {
            anyhow::bail!("fonte mudou o nº de canais ({}) ≠ esperado ({nch})", frame.n_channels);
        }
        let ingest_ts = unix_now_ns();
        let stored = Frame { ingest_ts_ns: ingest_ts, seq: frames, ..frame.clone() };
        wal.append(&stored).context("WAL append")?;
        ring.push(stored);
        frames += 1;
        if seg_start_device.is_none() {
            seg_start_device = Some(frame.device_ts_ns);
            seg_start_ingest = Some(ingest_ts);
        }
        seg_pairs.push((frame.device_ts_ns, ingest_ts));
        for c in 0..nch {
            seg_data[c].extend_from_slice(frame.channel(c));
        }
        total_samples += frame.n_samples as u64;
        if seg_data[0].len() >= flush_samples {
            flush_segment!();
        }
    }
    flush_segment!();
    wal.sync()?;
    let wal_bytes = wal.bytes_written();

    Ok(RecordReport {
        session_id: session_id.to_string(),
        subject_id: subject_id.to_string(),
        device: format!("{} ({})", info.name, info.connection),
        channels: nch,
        channel_names: names,
        sample_rate_hz: rate,
        frames,
        samples_per_channel: total_samples,
        seconds: total_samples as f64 / rate,
        wal_bytes,
        ring_dropped_frames: ring.dropped(),
        segments: seg_reports,
        elapsed_ms: t0.elapsed().as_millis(),
    })
}

// ---------------- cluster: replicação + fan-out (ADR-0007) ----------------

/// Lê os bytes de um segmento da sessão (para replicação entre nós).
pub fn segment_bytes(db: &Path, session_id: &str, seq: u64) -> Result<(String, Vec<u8>)> {
    let catalog = Catalog::open(db).context("abrir catálogo")?;
    let seg = catalog.list_segments(Some(session_id))?.into_iter()
        .find(|s| s.seq == seq as i64)
        .with_context(|| format!("segmento {session_id}#{seq} não encontrado"))?;
    let bytes = std::fs::read(resolve_segment_path(db, &seg.path))?;
    Ok((seg.file_name, bytes))
}

/// Recebe um segmento replicado de um peer: grava o arquivo (se ausente),
/// garante sujeito/rig/sessão mínimos e registra no catálogo local.
/// Idempotente: mesmo `file_name` ⇒ mesma operação, sem duplicar.
pub fn import_segment_bytes(
    db: &Path,
    file_name: &str,
    data: &[u8],
    session_id: &str,
    subject_id: &str,
    protocol: &str,
) -> Result<()> {
    use std::io::Write;
    if file_name.contains('/') || file_name.contains('\\') || !file_name.ends_with(".nsg") {
        anyhow::bail!("file_name de segmento inválido: {file_name}");
    }
    std::fs::create_dir_all(seg_dir(db))?;
    std::fs::create_dir_all(wal_dir(db))?;
    let dest = seg_dir(db).join(file_name);
    if !dest.exists() {
        let mut f = std::fs::File::create(&dest)?;
        f.write_all(data)?;
        f.sync_all()?;
        if let Ok(dir) = std::fs::File::open(seg_dir(db)) {
            let _ = dir.sync_all();
        }
    }
    let reader = SegmentReader::open(&dest).context("validar segmento replicado")?;
    reader.verify().context("CRC do segmento replicado")?;
    let header = &reader.header;
    let catalog = Catalog::open(db).context("abrir catálogo")?;
    let rig_id = format!("rig-{}ch", header.n_channels);
    catalog.upsert_subject(subject_id, subject_id, protocol)?;
    catalog.upsert_rig(&rig_id, "Réplica de cluster", "{}")?;
    let electrodes: Vec<(&str, f64, f64, f64, &str)> = header
        .channel_names
        .iter()
        .map(|name| (name.as_str(), 0.0, 0.0, 0.0, "replica"))
        .collect();
    catalog.add_electrodes_batch(&rig_id, &electrodes)?;
    catalog.create_session(&SessionRow {
        session_id: session_id.to_string(),
        subject_id: subject_id.to_string(),
        rig_id,
        protocol: protocol.to_string(),
        started_at: String::new(),
        sample_rate_hz: header.sample_rate_hz,
    }, &serde_json::to_string(&header.clock)?)?;
    let bytes_raw: usize = header.n_channels * header.n_samples_per_channel * 2;
    let bytes_comp = std::fs::metadata(&dest)?.len() as usize;
    catalog.record_segment(
        &format!("seg-{session_id}-{}-shard{}", header.seq, header.shard_index), session_id,
        &format!("segments/{file_name}"), header.seq,
        header.start_device_ts_ns, header.end_device_ts_ns,
        header.n_channels, header.n_samples_per_channel,
        bytes_raw, bytes_comp, &serde_json::to_string(header)?,
    )?;
    Ok(())
}

/// Mescla resultados de janelas de vários nós (fan-out):
/// 1) deduplica réplicas idênticas por `(segment_file, start_device_ts_ns)`;
/// 2) combina shards distintos de uma mesma janela `(segment_seq, window_index, start_device_ts_ns)`
///    ponderando RMS e bandpower pelo nº de canais de cada shard (`docs/SCALE_DESIGN.md §2`).
pub fn merge_cluster_windows(local: QueryWindowsResult, peer_results: &[QueryWindowsResult]) -> QueryWindowsResult {
    let mut seen_files: std::collections::HashSet<String> = local.windows.iter().map(|w| w.segment_file.clone()).collect();
    let mut seen_windows: std::collections::HashSet<(String, i64)> = local.windows.iter()
        .map(|w| (w.segment_file.clone(), w.start_device_ts_ns)).collect();
    let mut explain = local.explain.clone();
    let mut deduped = local.windows;
    for peer in peer_results {
        let mut contributed = false;
        for w in &peer.windows {
            let key = (w.segment_file.clone(), w.start_device_ts_ns);
            if seen_windows.insert(key) {
                seen_files.insert(w.segment_file.clone());
                deduped.push(w.clone());
                contributed = true;
            }
        }
        if contributed {
            explain.blocks_total += peer.explain.blocks_total;
            explain.blocks_read += peer.explain.blocks_read;
            explain.blocks_pruned += peer.explain.blocks_pruned;
        }
    }

    // Mescla shards distintos da mesma janela temporal (ex.: shard0 no nó 1 + shard1 no nó 2)
    let mut grouped: std::collections::BTreeMap<(u64, usize, i64), Vec<WindowSummary>> =
        std::collections::BTreeMap::new();
    for w in deduped {
        grouped
            .entry((w.segment_seq, w.window_index, w.start_device_ts_ns))
            .or_default()
            .push(w);
    }
    let mut windows = Vec::with_capacity(grouped.len());
    for (_, mut group) in grouped {
        if group.len() == 1 {
            windows.push(group.pop().unwrap());
            continue;
        }
        group.sort_by(|a, b| a.segment_file.cmp(&b.segment_file));
        let first = group[0].clone();
        let mut total_ch = 0usize;
        let mut rms_sum = 0.0f64;
        let mut bp_sum = [0.0f64; 5];
        let mut max_clip = 0.0f64;
        let mut any_flat = false;
        let mut ch_names = Vec::new();
        for w in &group {
            let k = w.channels_used.max(1) as f64;
            total_ch += w.channels_used;
            rms_sum += w.mean_rms * k;
            for b in 0..5 {
                bp_sum[b] += w.bandpower_mean[b] * k;
            }
            if w.max_clipping_ratio > max_clip {
                max_clip = w.max_clipping_ratio;
            }
            any_flat |= w.any_flatline;
            ch_names.extend(w.channel_names_used.iter().cloned());
        }
        let denom = total_ch.max(1) as f64;
        let mut bp_mean = [0.0f64; 5];
        for b in 0..5 {
            bp_mean[b] = bp_sum[b] / denom;
        }
        windows.push(WindowSummary {
            segment_file: first.segment_file,
            segment_seq: first.segment_seq,
            window_index: first.window_index,
            start_sample: first.start_sample,
            start_device_ts_ns: first.start_device_ts_ns,
            channels_used: total_ch,
            channel_names_used: ch_names,
            mean_rms: rms_sum / denom,
            max_clipping_ratio: max_clip,
            bandpower_mean: bp_mean,
            any_flatline: any_flat,
        });
    }
    windows.sort_by_key(|w| (w.start_device_ts_ns, w.window_index));
    explain.segments = seen_files.len();
    QueryWindowsResult { windows, explain, ..local }
}

#[derive(Debug, Serialize)]
pub struct ZarrImportReport {
    pub session_id: String,
    pub subject_id: String,
    pub source_path: String,
    pub channels: usize,
    pub sample_rate_hz: f64,
    pub samples_per_channel: usize,
    pub frames: u64,
    pub segments: Vec<SegmentReport>,
    pub elapsed_ms: u128,
}

/// Importa array Zarr v2 `[canais × amostras]` pelo caminho durável padrão.
pub fn import_zarr(
    db: &Path,
    path: &Path,
    session_id: &str,
    subject_id: &str,
    protocol: &str,
    sample_rate_hz: f64,
    flush_seconds: usize,
) -> Result<ZarrImportReport> {
    let t0 = std::time::Instant::now();
    let z = neuralsgbd_storage::read_zarr(path)
        .with_context(|| format!("ler Zarr {}", path.display()))?;
    let names = default_channel_names(z.n_channels);
    let channels_data: Vec<Vec<i16>> = (0..z.n_channels)
        .map(|c| z.data[c * z.n_samples..(c + 1) * z.n_samples]
            .iter().map(|&v| v.round().clamp(i16::MIN as f64, i16::MAX as f64) as i16).collect())
        .collect();
    std::fs::create_dir_all(wal_dir(db))?;
    std::fs::create_dir_all(seg_dir(db))?;
    let catalog = Catalog::open(db).context("abrir catálogo")?;
    let rig_id = format!("zarr-{}ch", z.n_channels);
    catalog.upsert_subject(subject_id, subject_id, protocol)?;
    catalog.upsert_rig(&rig_id, &format!("Zarr {}ch", z.n_channels), "{}")?;
    let electrodes: Vec<(&str, f64, f64, f64, &str)> = names
        .iter()
        .map(|name| (name.as_str(), 0.0, 0.0, 0.0, "zarr"))
        .collect();
    catalog.add_electrodes_batch(&rig_id, &electrodes)?;
    let clock = ClockSync::new(0, 5_000_000);
    catalog.create_session(&SessionRow {
        session_id: session_id.to_string(),
        subject_id: subject_id.to_string(),
        rig_id,
        protocol: protocol.to_string(),
        started_at: String::new(),
        sample_rate_hz,
    }, &serde_json::to_string(&clock)?)?;

    let frame_samples = 256usize;
    let mut wal = neuralsgbd_storage::AnyWalWriter::open(
        &wal_dir(db).join(format!("{session_id}.wal")), 16, false).context("abrir WAL")?;
    let mut seq = 0u64;
    let mut start = 0usize;
    while start < z.n_samples {
        let ns = frame_samples.min(z.n_samples - start);
        let mut data = Vec::with_capacity(z.n_channels * ns);
        for c in 0..z.n_channels {
            data.extend_from_slice(&channels_data[c][start..start + ns]);
        }
        let device_ts = (start as f64 * 1e9 / sample_rate_hz) as i64;
        let frame = Frame::new(seq, device_ts, clock.device_to_ingest(device_ts),
            z.n_channels as u16, ns as u16, data).context("frame Zarr")?;
        wal.append(&frame)?;
        seq += 1;
        start += ns;
    }
    wal.sync()?;
    drop(wal);

    let flush_samples = ((sample_rate_hz * flush_seconds as f64) as usize).max(1);
    let mut reports = Vec::new();
    let mut seg_seq = 0u64;
    let mut off = 0usize;
    while off < z.n_samples {
        let len = flush_samples.min(z.n_samples - off);
        let mut data = Vec::with_capacity(z.n_channels * len);
        for c in 0..z.n_channels {
            data.extend_from_slice(&channels_data[c][off..off + len]);
        }
        let dt = 1e9 / sample_rate_hz;
        let chunk = SignalChunk {
            session_id: session_id.to_string(),
            channel_names: names.clone(),
            missing_channels: Vec::new(),
            channel_scales: Vec::new(),
            channel_offsets: Vec::new(),
            shard_index: 0,
            shard_count: 1,
            sample_rate_hz,
            start_device_ts_ns: (off as f64 * dt) as i64,
            start_ingest_ts_ns: clock.device_to_ingest((off as f64 * dt) as i64),
            end_device_ts_ns: ((off + len) as f64 * dt) as i64,
            data,
        };
        let file_name = format!("{}_{:06}_{}.nsg", session_id, seg_seq, chunk.start_device_ts_ns);
        let info = write_segment(seg_dir(db).join(&file_name), seg_seq, &chunk, clock)?;
        catalog.record_segment(
            &format!("seg-{session_id}-{seg_seq}"), session_id, &format!("segments/{file_name}"), seg_seq,
            chunk.start_device_ts_ns, chunk.end_device_ts_ns, z.n_channels, len,
            info.bytes_raw, info.bytes_compressed, &serde_json::to_string(&info.header)?,
        )?;
        reports.push(SegmentReport {
            seq: seg_seq, file_name, samples_per_channel: len,
            bytes_raw: info.bytes_raw, bytes_compressed: info.bytes_compressed,
            compression_ratio: info.compression_ratio(),
        });
        seg_seq += 1;
        off += len;
    }
    Ok(ZarrImportReport {
        session_id: session_id.to_string(),
        subject_id: subject_id.to_string(),
        source_path: path.display().to_string(),
        channels: z.n_channels,
        sample_rate_hz,
        samples_per_channel: z.n_samples,
        frames: seq,
        segments: reports,
        elapsed_ms: t0.elapsed().as_millis(),
    })
}

// ---------------- ALIGN_NEAREST + SPLIT BY (Fase 3) ----------------

#[derive(Debug, Clone)]
pub struct LoadedSession {
    pub channel_names: Vec<String>,
    pub sample_rate_hz: f64,
    /// Channel-major concatenando todos os segmentos da sessão.
    pub data: Vec<i16>,
    /// Timestamps de ingestão por amostra (timeline comum entre sessões).
    pub ingest_ts: Vec<i64>,
    #[allow(dead_code)]
    pub n_samples: usize,
}

/// Carrega a sessão inteira convertendo cada segmento para a timeline de
/// ingestão via relógio duplo do header (`device_to_ingest`).
pub fn load_session_signal(db: &Path, session_id: &str) -> Result<LoadedSession> {
    let catalog = Catalog::open(db).context("abrir catálogo")?;
    let segments = catalog.list_segments(Some(session_id))?;
    if segments.is_empty() {
        anyhow::bail!("sessão {session_id} sem segmentos");
    }
    let total_samples: usize = segments.iter().map(|s| s.n_samples.max(0) as usize).sum();
    let nch_expected = segments[0].n_channels.max(0) as usize;
    let mut names: Option<Vec<String>> = None;
    let mut data: Vec<i16> = vec![0i16; nch_expected * total_samples];
    let mut ingest_ts: Vec<i64> = Vec::with_capacity(total_samples);
    let mut rate = 0.0f64;
    let mut sample_offset = 0usize;
    for seg in &segments {
        let reader = SegmentReader::open(resolve_segment_path(db, &seg.path))?;
        if names.is_none() {
            names = Some(reader.header.channel_names.clone());
            rate = reader.header.sample_rate_hz;
        }
        let chunk = reader.read_chunk()?;
        let nch = chunk.n_channels();
        let ns = chunk.n_samples_per_channel();
        let dt = 1e9 / reader.header.sample_rate_hz;
        for i in 0..ns {
            let dev = reader.header.start_device_ts_ns + (i as f64 * dt) as i64;
            ingest_ts.push(reader.header.clock.device_to_ingest(dev));
        }
        if nch == nch_expected && sample_offset + ns <= total_samples {
            for c in 0..nch {
                let dst = c * total_samples + sample_offset;
                data[dst..dst + ns].copy_from_slice(chunk.channel(c));
            }
        } else {
            // Fallback defensivo caso catálogo divirja dos cabeçalhos em disco
            let prev_ns = sample_offset;
            let new_total = prev_ns + ns;
            let mut merged = vec![0i16; nch * new_total];
            for c in 0..nch {
                if prev_ns > 0 {
                    merged[c * new_total..c * new_total + prev_ns]
                        .copy_from_slice(&data[c * prev_ns..(c + 1) * prev_ns]);
                }
                merged[c * new_total + prev_ns..(c + 1) * new_total]
                    .copy_from_slice(chunk.channel(c));
            }
            data = merged;
        }
        sample_offset += ns;
    }
    Ok(LoadedSession {
        channel_names: names.unwrap_or_default(),
        sample_rate_hz: rate,
        n_samples: ingest_ts.len(),
        data,
        ingest_ts,
    })
}

#[derive(Debug, Serialize)]
pub struct AlignReport {
    pub primary_session: String,
    pub secondary_session: String,
    pub primary_rate_hz: f64,
    pub secondary_rate_hz: f64,
    pub target_rate_hz: f64,
    pub output_samples: usize,
    pub secondary_channels: usize,
    pub overlap_start_ingest_ns: i64,
    pub overlap_end_ingest_ns: i64,
    pub secondary_aligned_mean_rms: f64,
    /// Amostras alinhadas (channel-major) — só via API Rust; CLI resume.
    #[serde(skip)]
    #[allow(dead_code)]
    pub aligned_data: Vec<i16>,
}

/// `ALIGN_NEAREST(secondary, target)` sobre a timeline do primário:
/// para cada instante da grade (taxa alvo ou ritmo do primário dentro do
/// overlap), usa a amostra secundária mais próxima no tempo de ingestão.
pub fn align_sessions(
    db: &Path,
    primary_id: &str,
    secondary_id: &str,
    target_rate: Option<f64>,
) -> Result<AlignReport> {
    let primary = load_session_signal(db, primary_id)?;
    let secondary = load_session_signal(db, secondary_id)?;
    let start = primary.ingest_ts.first().max(secondary.ingest_ts.first()).copied().unwrap_or(0);
    let end = primary.ingest_ts.last().min(secondary.ingest_ts.last()).copied().unwrap_or(0);
    if end < start {
        anyhow::bail!("sessões sem overlap temporal (primário [{start}..{end}], secundário [{},{}])",
            secondary.ingest_ts.first().copied().unwrap_or(0), secondary.ingest_ts.last().copied().unwrap_or(0));
    }
    let (grid, rate_used): (Vec<i64>, f64) = match target_rate {
        Some(r) if r > 0.0 => {
            let step = (1e9 / r) as i64;
            let n = ((end - start) / step + 1).max(0) as usize;
            ((0..n).map(|i| start + i as i64 * step).collect(), r)
        }
        _ => (
            primary.ingest_ts.iter().cloned().filter(|&t| t >= start && t <= end).collect(),
            primary.sample_rate_hz,
        ),
    };
    let aligned = neuralsgbd_dsp::align_nearest_timestamps(
        &secondary.data,
        secondary.channel_names.len(),
        &secondary.ingest_ts,
        &grid,
    );
    let n_out = grid.len();
    let mean_rms = if n_out > 0 && !secondary.channel_names.is_empty() {
        let nch = secondary.channel_names.len();
        (0..nch)
            .map(|c| channel_stats(&aligned[c * n_out..(c + 1) * n_out], rate_used).rms)
            .sum::<f64>() / nch as f64
    } else {
        0.0
    };
    Ok(AlignReport {
        primary_session: primary_id.to_string(),
        secondary_session: secondary_id.to_string(),
        primary_rate_hz: primary.sample_rate_hz,
        secondary_rate_hz: secondary.sample_rate_hz,
        target_rate_hz: rate_used,
        output_samples: n_out,
        secondary_channels: secondary.channel_names.len(),
        overlap_start_ingest_ns: start,
        overlap_end_ingest_ns: end,
        secondary_aligned_mean_rms: mean_rms,
        aligned_data: aligned,
    })
}

#[derive(Debug, Serialize)]
pub struct SplitResult {
    pub seed: u64,
    pub ratio_train: f64,
    pub train_subjects: Vec<String>,
    pub test_subjects: Vec<String>,
    pub train_sessions: Vec<String>,
    pub test_sessions: Vec<String>,
}

fn splitmix64(mut x: u64) -> u64 {
    x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    x ^ (x >> 31)
}

fn subject_hash(seed: u64, subject: &str) -> u64 {
    let mut h: u64 = 0xCBF2_9CE4_8422_2325; // FNV-1a
    for b in subject.bytes() {
        h ^= b as u64;
        h = h.wrapping_mul(0x0000_0100_0000_01B3);
    }
    splitmix64(h ^ seed.wrapping_add(0x9E37_79B9_7F4A_7C15))
}

/// `SPLIT BY subject_id RATIO (r, 1-r) SEED s`: determinístico e independente
/// da ordem de inserção — mesmos (sujeitos, seed) ⇒ mesmo split em qualquer nó.
pub fn split_by_subject(db: &Path, ratio_train: f64, seed: u64) -> Result<SplitResult> {
    if !(0.0..=1.0).contains(&ratio_train) {
        anyhow::bail!("ratio_train fora de [0,1]: {ratio_train}");
    }
    let catalog = Catalog::open(db).context("abrir catálogo")?;
    let mut subjects: Vec<String> = catalog.list_subjects()?.into_iter().map(|s| s.subject_id).collect();
    subjects.sort();
    subjects.sort_by_key(|s| subject_hash(seed, s));
    let n = subjects.len();
    let mut n_train = (ratio_train * n as f64).round() as usize;
    if n >= 2 && ratio_train > 0.0 && ratio_train < 1.0 {
        n_train = n_train.clamp(1, n - 1);
    }
    let train_subjects: Vec<String> = subjects[..n_train.min(n)].to_vec();
    let test_subjects: Vec<String> = if n_train < n { subjects[n_train..].to_vec() } else { Vec::new() };
    let sessions = catalog.list_sessions()?;
    let in_train = |sess_subject: &str| train_subjects.iter().any(|s| s == sess_subject);
    Ok(SplitResult {
        seed,
        ratio_train,
        train_sessions: sessions.iter().filter(|s| in_train(&s.subject_id)).map(|s| s.session_id.clone()).collect(),
        test_sessions: sessions.iter().filter(|s| !in_train(&s.subject_id)).map(|s| s.session_id.clone()).collect(),
        train_subjects,
        test_subjects,
    })
}

/// Adiciona uma anotação append-only (evento de protocolo: cue, trial,
/// estimulação, mudança de modo treino→controle…) a uma sessão.
/// `offset_s` é relativo ao início (device_ts do 1º segmento) da sessão;
/// com `supersedes`, cria a próxima versão da cadeia (nunca edita a anterior).
pub fn add_annotation(
    db: &Path,
    session_id: &str,
    offset_s: f64,
    kind: &str,
    payload_json: &str,
    supersedes: Option<&str>,
) -> Result<i64> {
    let catalog = Catalog::open(db).context("abrir catálogo")?;
    let segments = catalog.list_segments(Some(session_id))?;
    let (device_ts, ingest_ts) = if let Some(first) = segments.first() {
        let reader = SegmentReader::open(resolve_segment_path(db, &first.path))?;
        let dev = reader.header.start_device_ts_ns + (offset_s * 1e9) as i64;
        (dev, reader.header.clock.device_to_ingest(dev))
    } else {
        let dev = (offset_s * 1e9) as i64;
        (dev, dev)
    };
    let nanos = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos()).unwrap_or(0);
    catalog.add_annotation(&neuralsgbd_catalog::Annotation {
        annotation_id: format!("ann-{session_id}-{nanos}"),
        session_id: session_id.to_string(),
        device_ts_ns: device_ts,
        ingest_ts_ns: ingest_ts,
        kind: kind.to_string(),
        payload_json: payload_json.to_string(),
        version: 0,
        supersedes_id: supersedes.map(|s| s.to_string()),
    }).context("inserir anotação")
}

/// Origem (device_ts do 1º segmento + relógio) p/ converter offsets em segundos.
fn session_origin(db: &Path, session_id: &str) -> Result<(i64, ClockSync)> {
    let catalog = Catalog::open(db).context("abrir catálogo")?;
    let segments = catalog.list_segments(Some(session_id))?;
    match segments.first() {
        Some(first) => {
            let reader = SegmentReader::open(resolve_segment_path(db, &first.path))?;
            Ok((reader.header.start_device_ts_ns, reader.header.clock))
        }
        None => Ok((0, ClockSync::new(0, 0))),
    }
}

fn nanos_now() -> u128 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos()).unwrap_or(0)
}

/// Registra uma unidade isolada (pós spike-sorting) numa sessão/canal/área.
pub fn register_unit(
    db: &Path,
    session_id: &str,
    channel_name: &str,
    area: &str,
    sorting_quality: Option<f64>,
) -> Result<neuralsgbd_catalog::UnitRow> {
    let unit = neuralsgbd_catalog::UnitRow {
        unit_id: format!("unit-{session_id}-{}", nanos_now()),
        session_id: session_id.to_string(),
        channel_name: channel_name.to_string(),
        area: area.to_string(),
        waveform_json: "{}".into(),
        sorting_quality,
    };
    Catalog::open(db)?.create_unit(&unit)?;
    Ok(unit)
}

/// Registra spikes (offsets em segundos desde o início da sessão da unidade).
pub fn add_spikes_seconds(db: &Path, unit_id: &str, offsets_s: &[f64]) -> Result<usize> {
    let catalog = Catalog::open(db)?;
    let unit = catalog.get_unit(unit_id)?;
    let (origin, clock) = session_origin(db, &unit.session_id)?;
    let device: Vec<i64> = offsets_s.iter().map(|&s| origin + (s * 1e9) as i64).collect();
    let ingest: Vec<i64> = device.iter().map(|&d| clock.device_to_ingest(d)).collect();
    Ok(catalog.add_spikes(unit_id, &device, &ingest)?)
}

/// Registra um pulso de estimulação (ICMS/FES/DCS) com parâmetros.
pub fn add_pulse_at(
    db: &Path,
    session_id: &str,
    offset_s: f64,
    channel_name: &str,
    amplitude_ua: Option<f64>,
    freq_hz: Option<f64>,
    width_ms: Option<f64>,
) -> Result<neuralsgbd_catalog::PulseRow> {
    let (origin, clock) = session_origin(db, session_id)?;
    let device = origin + (offset_s * 1e9) as i64;
    let pulse = neuralsgbd_catalog::PulseRow {
        pulse_id: format!("pulse-{session_id}-{}", nanos_now()),
        session_id: session_id.to_string(),
        device_ts_ns: device,
        ingest_ts_ns: clock.device_to_ingest(device),
        channel_name: channel_name.to_string(),
        amplitude_ua,
        freq_hz,
        width_ms,
        payload_json: "{}".into(),
    };
    Catalog::open(db)?.add_pulse(&pulse)?;
    Ok(pulse)
}

/// Registra um decodificador treinado (reprodutibilidade treino→controle).
pub fn register_decoder(
    db: &Path,
    name: &str,
    algorithm: &str,
    trained_on_session: &str,
    params_json: &str,
) -> Result<neuralsgbd_catalog::DecoderRow> {
    let row = neuralsgbd_catalog::DecoderRow {
        decoder_id: format!("dec-{name}-{}", nanos_now()),
        name: name.to_string(),
        algorithm: algorithm.to_string(),
        trained_on_session: trained_on_session.to_string(),
        params_json: params_json.to_string(),
    };
    Catalog::open(db)?.register_decoder(&row)?;
    Ok(row)
}

#[derive(Debug, Serialize)]
pub struct SimilarWindow {
    pub segment_file: String,
    pub segment_seq: u64,
    pub window_index: usize,
    pub start_sample: usize,
    pub distance: f32,
}

/// Busca HNSW das janelas espectralmente mais similares à janela de referência
/// (cross-window na sessão; estende p/ cross-subject indexando várias sessões).
pub fn similar_windows(
    db: &Path,
    session_id: &str,
    segment_seq: u64,
    window_index: usize,
    k: usize,
) -> Result<Vec<SimilarWindow>> {
    let result = query_windows(db, session_id, 1.0, 1.0, 0.01)?;
    let windows = &result.windows;
    let ref_pos = windows.iter().position(|w| w.segment_seq == segment_seq && w.window_index == window_index)
        .with_context(|| format!("janela seg#{segment_seq} idx {window_index} não encontrada em {session_id}"))?;
    let embeddings: Vec<[f32; 5]> = windows.iter()
        .map(|w| neuralsgbd_storage::bandpower_embedding(&w.bandpower_mean)).collect();
    let index = neuralsgbd_storage::WindowIndex::build(&embeddings);
    let hits = index.search(&embeddings[ref_pos], k + 1);
    Ok(hits.into_iter()
        .filter(|(id, _)| *id != ref_pos)
        .take(k)
        .map(|(id, dist)| {
            let w = &windows[id];
            SimilarWindow {
                segment_file: w.segment_file.clone(),
                segment_seq: w.segment_seq,
                window_index: w.window_index,
                start_sample: w.start_sample,
                distance: dist,
            }
        }).collect())
}

#[derive(Debug, Serialize)]
pub struct TailFrame {
    pub seq: u64,
    pub device_ts_ns: i64,
    pub ingest_ts_ns: i64,
    pub n_channels: u16,
    pub n_samples: u16,
    pub mean_rms: f64,
}

pub fn summarize_tail_frame(f: &Frame) -> TailFrame {
    let n = f.data.len().max(1) as f64;
    let rms = (f.data.iter().map(|&x| (x as f64).powi(2)).sum::<f64>() / n).sqrt();
    TailFrame {
        seq: f.seq,
        device_ts_ns: f.device_ts_ns,
        ingest_ts_ns: f.ingest_ts_ns,
        n_channels: f.n_channels,
        n_samples: f.n_samples,
        mean_rms: rms,
    }
}

/// Publica um frame ao vivo diretamente no `LiveHub` (acordando assinantes
/// WebSocket/SSE/Flight em < 1 ms) e persiste no WAL da sessão.
pub fn ingest_live_frame(
    db: &Path,
    session_id: &str,
    device_ts_ns: i64,
    n_channels: u16,
    n_samples: u16,
    data: Vec<i16>,
) -> Result<TailFrame> {
    std::fs::create_dir_all(wal_dir(db))?;
    let ring = LiveHub::global().ring_for(session_id);
    let seq = ring.latest_seq().map(|s| s + 1).unwrap_or(0);
    let ingest_ts = unix_now_ns();
    let frame = Frame::new(seq, device_ts_ns, ingest_ts, n_channels, n_samples, data)?;
    let wal_path = wal_dir(db).join(format!("{session_id}.wal"));
    let mut wal = neuralsgbd_storage::AnyWalWriter::open(&wal_path, 0, false).context("abrir WAL")?;
    wal.append(&frame).context("WAL append live")?;
    let summary = summarize_tail_frame(&frame);
    ring.push(frame);
    Ok(summary)
}

/// Últimos `frames` do WAL de uma sessão (acesso closed-loop aos quadros
/// recentes, antes/depois do flush em segmentos). Leitura tolerante a cauda
/// parcial de crash (usa só registros com CRC válido).
pub fn tail_frames(db: &Path, session_id: &str, frames: usize) -> Result<Vec<TailFrame>> {
    let (out, _) = tail_frames_since(db, session_id, 0, frames)?;
    Ok(out)
}

/// Leitura incremental do WAL a partir de `start_offset`: retorna até os
/// `max_frames` últimos quadros novos e o novo offset válido (O(novos bytes)).
pub fn tail_frames_since(
    db: &Path,
    session_id: &str,
    start_offset: u64,
    max_frames: usize,
) -> Result<(Vec<TailFrame>, u64)> {
    let wal_path = wal_dir(db).join(format!("{session_id}.wal"));
    let scan = neuralsgbd_storage::read_wal_from(&wal_path, start_offset)
        .with_context(|| format!("ler WAL {}", wal_path.display()))?;
    let skip = scan.frames.len().saturating_sub(max_frames.max(1));
    let out = scan.frames.iter().skip(skip).map(summarize_tail_frame).collect();
    Ok((out, scan.valid_bytes))
}

// ---------------- consultas / visualização ----------------

#[derive(Debug, Serialize, serde::Deserialize, Clone, Default)]
pub struct ExplainInfo {
    pub segments: usize,
    pub blocks_total: usize,
    pub blocks_read: usize,
    pub blocks_pruned: usize,
}

#[derive(Debug, Serialize, serde::Deserialize, Clone)]
pub struct WindowSummary {
    pub segment_file: String,
    pub segment_seq: u64,
    pub window_index: usize,
    pub start_sample: usize,
    pub start_device_ts_ns: i64,
    pub channels_used: usize,
    pub channel_names_used: Vec<String>,
    pub mean_rms: f64,
    pub max_clipping_ratio: f64,
    pub bandpower_mean: [f64; 5],
    pub any_flatline: bool,
}

#[derive(Debug, Serialize, serde::Deserialize, Clone)]
pub struct QueryWindowsResult {
    pub session_id: String,
    pub duration_s: f64,
    pub step_s: f64,
    pub max_clipping: f64,
    pub explain: ExplainInfo,
    pub windows: Vec<WindowSummary>,
}

#[derive(Debug, Clone)]
pub struct QueryWindowsOpts {
    pub duration_s: f64,
    pub step_s: f64,
    pub max_clipping: f64,
    /// Aplica Common Average Reference (CAR) antes de calcular RMS/bandpower.
    pub car: bool,
    /// Nomes ou prefixos de canais excluídos da média CAR (ex.: `["EOG1","EOG2"]`).
    pub exclude_car: Vec<String>,
    /// Subconjunto opcional de canais a incluir.
    pub channels: Option<Vec<String>>,
    /// Recorte temporal opcional [start_s, end_s] relativo ao início da sessão.
    pub start_s: Option<f64>,
    pub end_s: Option<f64>,
}

impl Default for QueryWindowsOpts {
    fn default() -> Self {
        Self {
            duration_s: 1.0,
            step_s: 1.0,
            max_clipping: 0.01,
            car: false,
            exclude_car: Vec::new(),
            channels: None,
            start_s: None,
            end_s: None,
        }
    }
}

fn query_segment_windows(
    db: &Path,
    seg: &SegmentRow,
    session_start_ts: i64,
    opts: &QueryWindowsOpts,
) -> Result<(usize, usize, usize, Vec<WindowSummary>)> {
    let min_ts = opts.start_s.map(|s| session_start_ts + (s * 1e9) as i64);
    let max_ts = opts.end_s.map(|s| session_start_ts + (s * 1e9) as i64);
    if let Some(mn) = min_ts {
        if seg.end_device_ts_ns < mn {
            return Ok((0, 0, 0, Vec::new()));
        }
    }
    if let Some(mx) = max_ts {
        if seg.start_device_ts_ns > mx {
            return Ok((0, 0, 0, Vec::new()));
        }
    }

    let path = resolve_segment_path(db, &seg.path);
    let reader = SegmentReader::open(&path).with_context(|| format!("abrir {}", path.display()))?;
    let blocks_total = reader.blocks.len();
    let rate = reader.header.sample_rate_hz;
    let dur = (opts.duration_s * rate) as usize;
    let step = (opts.step_s * rate).max(1.0) as usize;
    let mut windows = Vec::new();
    let has_custom_filters = opts.car || opts.channels.is_some() || min_ts.is_some() || max_ts.is_some();

    // Fast path: sem CAR/recorte customizado e janela única cobrindo o segmento
    // inteiro → responde direto dos zone maps do cabeçalho, sem descomprimir!
    if !has_custom_filters && dur > 0 && dur == reader.header.n_samples_per_channel && step >= dur {
        let mut kept_names = Vec::new();
        let mut rms_sum = 0.0;
        let mut bp_sum = [0.0; 5];
        let mut max_clip = 0.0f64;
        let mut any_flat = false;
        let mut pruned = 0usize;
        for block in &reader.blocks {
            let s = &block.stats;
            if s.clipping_ratio <= opts.max_clipping && !s.flatline {
                kept_names.push(reader.header.channel_names[block.channel_idx].clone());
                rms_sum += s.rms;
                max_clip = max_clip.max(s.clipping_ratio);
                any_flat |= s.flatline;
                for b in 0..5 { bp_sum[b] += s.bandpower[b]; }
            } else {
                pruned += 1;
            }
        }
        if !kept_names.is_empty() {
            let nch = kept_names.len() as f64;
            windows.push(WindowSummary {
                segment_file: seg.file_name.clone(),
                segment_seq: seg.seq as u64,
                window_index: 0,
                start_sample: 0,
                start_device_ts_ns: reader.header.start_device_ts_ns,
                channels_used: kept_names.len(),
                channel_names_used: kept_names,
                mean_rms: rms_sum / nch,
                max_clipping_ratio: max_clip,
                bandpower_mean: bp_sum.map(|v| v / nch),
                any_flatline: any_flat,
            });
        }
        return Ok((blocks_total, 0, pruned, windows));
    }

    let max_clipping = opts.max_clipping;
    let (chunk, read, pruned) =
        reader.read_chunk_where(|s| s.clipping_ratio <= max_clipping && !s.flatline)?;
    if chunk.n_channels() == 0 {
        return Ok((blocks_total, read, pruned, windows));
    }
    let nsamp = chunk.n_samples_per_channel();
    // Índices de canais selecionados após filtro opcional `--channels`
    let selected_idxs: Vec<usize> = match &opts.channels {
        Some(wanted) => chunk
            .channel_names
            .iter()
            .enumerate()
            .filter(|(_, n)| wanted.iter().any(|w| w == *n))
            .map(|(i, _)| i)
            .collect(),
        None => (0..chunk.n_channels()).collect(),
    };
    if selected_idxs.is_empty() {
        return Ok((blocks_total, read, pruned, windows));
    }
    let selected_names: Vec<String> = selected_idxs
        .iter()
        .map(|&i| chunk.channel_names[i].clone())
        .collect();

    // Se CAR estiver ativo, re-referencia todo o chunk uma única vez (channel-major).
    let car_buf: Option<Vec<f32>> = if opts.car {
        let exclude: Vec<bool> = chunk
            .channel_names
            .iter()
            .map(|name| {
                opts.exclude_car
                    .iter()
                    .any(|ex| name == ex || name.starts_with(ex))
            })
            .collect();
        Some(re_reference_car(&chunk.data, chunk.n_channels(), nsamp, &exclude))
    } else {
        None
    };

    for (wi, start) in signal_window_starts(nsamp, dur, step).iter().enumerate() {
        let win_ts = chunk.start_device_ts_ns + (*start as f64 * 1e9 / rate) as i64;
        if let Some(mn) = min_ts {
            if win_ts < mn {
                continue;
            }
        }
        if let Some(mx) = max_ts {
            if win_ts > mx {
                break;
            }
        }
        let n_sel = selected_idxs.len();
        let workers = std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(1)
            .min(n_sel.max(1));
        let (rms_sum, bp_sum, max_clip, any_flat) = if workers > 1 && n_sel >= 32 {
            let per = (n_sel + workers - 1) / workers;
            let car_ref = car_buf.as_deref();
            let chunk_ref = &chunk;
            let s0 = *start;
            std::thread::scope(|scope| {
                let mut handles = Vec::new();
                for slice_idxs in selected_idxs.chunks(per) {
                    handles.push(scope.spawn(move || {
                        let mut r_sum = 0.0f64;
                        let mut b_sum = [0.0f64; 5];
                        let mut m_clip = 0.0f64;
                        let mut flat = false;
                        for &c in slice_idxs {
                            let st = if let Some(car_data) = car_ref {
                                window_channel_stats_f32(&car_data[c * nsamp + s0..c * nsamp + s0 + dur], rate)
                            } else {
                                window_channel_stats(&chunk_ref.channel(c)[s0..s0 + dur], rate)
                            };
                            r_sum += st.rms;
                            m_clip = m_clip.max(st.clipping_ratio);
                            flat |= st.flatline;
                            for b in 0..5 { b_sum[b] += st.bandpower[b]; }
                        }
                        (r_sum, b_sum, m_clip, flat)
                    }));
                }
                let (mut r_tot, mut b_tot, mut m_tot, mut f_tot) = (0.0f64, [0.0f64; 5], 0.0f64, false);
                for h in handles {
                    if let Ok((r, b, m, f)) = h.join() {
                        r_tot += r;
                        for i in 0..5 { b_tot[i] += b[i]; }
                        m_tot = m_tot.max(m);
                        f_tot |= f;
                    }
                }
                (r_tot, b_tot, m_tot, f_tot)
            })
        } else {
            let mut rms_sum = 0.0;
            let mut bp_sum = [0.0; 5];
            let mut max_clip = 0.0f64;
            let mut any_flat = false;
            for &c in &selected_idxs {
                let st = if let Some(ref car_data) = car_buf {
                    let slice = &car_data[c * nsamp + *start..c * nsamp + *start + dur];
                    window_channel_stats_f32(slice, rate)
                } else {
                    window_channel_stats(&chunk.channel(c)[*start..*start + dur], rate)
                };
                rms_sum += st.rms;
                max_clip = max_clip.max(st.clipping_ratio);
                any_flat |= st.flatline;
                for b in 0..5 { bp_sum[b] += st.bandpower[b]; }
            }
            (rms_sum, bp_sum, max_clip, any_flat)
        };
        let nch = n_sel as f64;
        windows.push(WindowSummary {
            segment_file: seg.file_name.clone(),
            segment_seq: seg.seq as u64,
            window_index: wi,
            start_sample: *start,
            start_device_ts_ns: win_ts,
            channels_used: selected_idxs.len(),
            channel_names_used: selected_names.clone(),
            mean_rms: rms_sum / nch,
            max_clipping_ratio: max_clip,
            bandpower_mean: bp_sum.map(|v| v / nch),
            any_flatline: any_flat,
        });
    }
    Ok((blocks_total, read, pruned, windows))
}

pub fn query_windows(
    db: &Path,
    session_id: &str,
    duration_s: f64,
    step_s: f64,
    max_clipping: f64,
) -> Result<QueryWindowsResult> {
    query_windows_with_opts(
        db,
        session_id,
        &QueryWindowsOpts { duration_s, step_s, max_clipping, ..Default::default() },
    )
}

pub fn query_windows_with_opts(
    db: &Path,
    session_id: &str,
    opts: &QueryWindowsOpts,
) -> Result<QueryWindowsResult> {
    let catalog = Catalog::open(db).context("abrir catálogo")?;
    let segments = catalog.list_segments(Some(session_id))?;
    let session_start_ts = segments.first().map(|s| s.start_device_ts_ns).unwrap_or(0);
    let mut explain = ExplainInfo { segments: segments.len(), blocks_total: 0, blocks_read: 0, blocks_pruned: 0 };
    let mut windows = Vec::new();
    let workers = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1)
        .min(segments.len().max(1));
    if workers <= 1 || segments.len() < 2 {
        for seg in &segments {
            let (bt, br, bp, mut w) = query_segment_windows(db, seg, session_start_ts, opts)?;
            explain.blocks_total += bt;
            explain.blocks_read += br;
            explain.blocks_pruned += bp;
            windows.append(&mut w);
        }
    } else {
        // Paraleliza por segmento (descompressão + CAR + FFT/bandpower independentes).
        let per = (segments.len() + workers - 1) / workers;
        let parts = std::thread::scope(|scope| -> Result<Vec<(usize, usize, usize, Vec<WindowSummary>)>> {
            let mut handles = Vec::new();
            let mut start = 0usize;
            while start < segments.len() {
                let end = (start + per).min(segments.len());
                let slice = &segments[start..end];
                handles.push(scope.spawn(move || -> Result<(usize, usize, usize, Vec<WindowSummary>)> {
                    let (mut bt, mut br, mut bp) = (0usize, 0usize, 0usize);
                    let mut local_w = Vec::new();
                    for seg in slice {
                        let (t, r, p, mut w) = query_segment_windows(db, seg, session_start_ts, opts)?;
                        bt += t;
                        br += r;
                        bp += p;
                        local_w.append(&mut w);
                    }
                    Ok((bt, br, bp, local_w))
                }));
                start = end;
            }
            let mut out = Vec::with_capacity(handles.len());
            for h in handles {
                match h.join() {
                    Ok(Ok(part)) => out.push(part),
                    Ok(Err(e)) => return Err(e),
                    Err(_) => anyhow::bail!("thread de query_windows falhou"),
                }
            }
            Ok(out)
        })?;
        for (bt, br, bp, mut w) in parts {
            explain.blocks_total += bt;
            explain.blocks_read += br;
            explain.blocks_pruned += bp;
            windows.append(&mut w);
        }
    }
    Ok(QueryWindowsResult {
        session_id: session_id.to_string(),
        duration_s: opts.duration_s,
        step_s: opts.step_s,
        max_clipping: opts.max_clipping,
        explain,
        windows: merge_shard_windows(windows),
    })
}

/// Mescla janelas de shards intra-sessão com o mesmo instante inicial:
/// RMS/bandpower ponderados por canais, clipping = máx, flatline = OR.
/// Sem sharding, os instantes são disjuntos e nada muda.
fn merge_shard_windows(windows: Vec<WindowSummary>) -> Vec<WindowSummary> {
    let mut by_ts: std::collections::BTreeMap<i64, WindowSummary> = std::collections::BTreeMap::new();
    for w in windows {
        match by_ts.get_mut(&w.start_device_ts_ns) {
            None => {
                by_ts.insert(w.start_device_ts_ns, w);
            }
            Some(cur) => {
                let (a, b) = (cur.channels_used as f64, w.channels_used as f64);
                let total = a + b;
                cur.mean_rms = (cur.mean_rms * a + w.mean_rms * b) / total;
                for i in 0..5 {
                    cur.bandpower_mean[i] =
                        (cur.bandpower_mean[i] * a + w.bandpower_mean[i] * b) / total;
                }
                cur.max_clipping_ratio = cur.max_clipping_ratio.max(w.max_clipping_ratio);
                cur.any_flatline = cur.any_flatline || w.any_flatline;
                cur.channels_used += w.channels_used;
                cur.channel_names_used.extend(w.channel_names_used);
            }
        }
    }
    by_ts.into_values().collect()
}

#[derive(Debug, Serialize)]
pub struct SignalView {
    pub session_id: String,
    pub segment_seq: u64,
    pub file_name: String,
    pub channel_names: Vec<String>,
    pub channel_index: usize,
    pub sample_rate_hz: f64,
    pub start_device_ts_ns: i64,
    pub original_samples: usize,
    pub stride: usize,
    pub samples: Vec<i16>,
    pub stats: ChannelStats,
}

pub fn signal_view(
    db: &Path,
    session_id: &str,
    segment_seq: u64,
    channel: Option<usize>,
    channel_name: Option<&str>,
    max_points: usize,
) -> Result<SignalView> {
    let catalog = Catalog::open(db).context("abrir catálogo")?;
    let segments = catalog.list_segments(Some(session_id))?;
    let seg = segments.iter().find(|s| s.seq == segment_seq as i64)
        .with_context(|| format!("segmento seq={segment_seq} da sessão {session_id} não encontrado"))?;
    let path = resolve_segment_path(db, &seg.path);
    let reader = SegmentReader::open(&path)?;
    let idx = match channel_name {
        Some(name) => reader.header.channel_names.iter().position(|n| n == name)
            .with_context(|| format!("canal {name} não existe neste segmento"))?,
        None => channel.unwrap_or(0),
    };
    let data = reader.read_channel(idx)?;
    let stats = reader.blocks.iter().find(|b| b.channel_idx == idx).map(|b| b.stats)
        .unwrap_or_else(|| channel_stats(&data, reader.header.sample_rate_hz));
    let stride = (data.len() / max_points.max(1)).max(1);
    let samples: Vec<i16> = data.iter().step_by(stride).cloned().collect();
    Ok(SignalView {
        session_id: session_id.to_string(),
        segment_seq,
        file_name: seg.file_name.clone(),
        channel_names: reader.header.channel_names.clone(),
        channel_index: idx,
        sample_rate_hz: reader.header.sample_rate_hz,
        start_device_ts_ns: reader.header.start_device_ts_ns,
        original_samples: data.len(),
        stride,
        samples,
        stats,
    })
}

#[derive(Debug, Serialize)]
pub struct SegmentDetail {
    #[serde(flatten)]
    pub row: SegmentRow,
    pub blocks: Vec<BlockQuality>,
}

#[derive(Debug, Serialize)]
pub struct BlockQuality {
    pub channel: String,
    #[serde(flatten)]
    pub stats: ChannelStats,
}

pub fn segments_with_quality(db: &Path, session_id: Option<&str>) -> Result<Vec<SegmentDetail>> {
    let catalog = Catalog::open(db).context("abrir catálogo")?;
    let mut out = Vec::new();
    for seg in catalog.list_segments(session_id)? {
        let path = resolve_segment_path(db, &seg.path);
        let reader = SegmentReader::open(&path)?;
        let blocks = reader.blocks.iter().map(|b| BlockQuality {
            channel: reader.header.channel_names[b.channel_idx].clone(),
            stats: b.stats,
        }).collect();
        out.push(SegmentDetail { row: seg, blocks });
    }
    Ok(out)
}

#[derive(Debug, Serialize)]
pub struct StatusInfo {
    pub db_dir: String,
    pub subjects: i64,
    pub sessions: i64,
    pub segments: i64,
    pub wal_files: usize,
    pub wal_bytes: u64,
    pub segment_bytes: u64,
}

pub fn status(db: &Path) -> Result<StatusInfo> {
    let catalog = Catalog::open(db).context("abrir catálogo")?;
    let (subjects, sessions, segments) = catalog.counts()?;
    let dir_bytes = |d: &Path| -> (usize, u64) {
        let mut n = 0usize; let mut total = 0u64;
        if let Ok(entries) = std::fs::read_dir(d) {
            for e in entries.flatten() {
                if let Ok(m) = e.metadata() { n += 1; total += m.len(); }
            }
        }
        (n, total)
    };
    let (wf, wb) = dir_bytes(&wal_dir(db));
    let (_, sb) = dir_bytes(&seg_dir(db));
    Ok(StatusInfo {
        db_dir: db.display().to_string(),
        subjects, sessions, segments,
        wal_files: wf, wal_bytes: wb, segment_bytes: sb,
    })
}

pub fn verify_db(db: &Path) -> Result<HashMap<String, String>> {
    let mut results = HashMap::new();
    let catalog = Catalog::open(db).context("abrir catálogo")?;
    for seg in catalog.list_segments(None)? {
        let path = resolve_segment_path(db, &seg.path);
        match SegmentReader::open(&path).and_then(|r| r.verify().map(|_| ())) {
            Ok(()) => { results.insert(seg.segment_id, "OK".into()); }
            Err(e) => { results.insert(seg.segment_id, format!("FALHA: {e}")); }
        }
    }
    for ev in catalog.list_event_segments(None, None)? {
        let path = resolve_segment_path(db, &ev.path);
        let check = match ev.kind.as_str() {
            "nse" => neuralsgbd_storage::NseReader::open(&path).and_then(|r| r.verify().map(|_| ())),
            "nss" => neuralsgbd_storage::NssReader::open(&path).and_then(|r| r.verify().map(|_| ())),
            other => Err(std::io::Error::new(std::io::ErrorKind::InvalidData, format!("tipo desconhecido: {other}"))),
        };
        match check {
            Ok(()) => { results.insert(ev.segment_id, format!("OK ({})", ev.kind)); }
            Err(e) => { results.insert(ev.segment_id, format!("FALHA: {e}")); }
        }
    }
    if let Ok(entries) = std::fs::read_dir(wal_dir(db)) {
        for e in entries.flatten() {
            let p = e.path();
            if p.extension().map(|x| x == "wal").unwrap_or(false) {
                match read_wal(&p) {
                    Ok(scan) => {
                        let s = if scan.corrupt_tail {
                            format!("{} registros válidos, cauda corrupta ({}B) — rode recover",
                                scan.frames.len(), scan.total_bytes - scan.valid_bytes)
                        } else {
                            format!("OK ({} registros)", scan.frames.len())
                        };
                        results.insert(p.file_name().unwrap().to_string_lossy().into_owned(), s);
                    }
                    Err(e) => { results.insert(p.display().to_string(), format!("FALHA: {e}")); }
                }
            }
        }
    }
    Ok(results)
}

/// Backup completo e consistente: catálogo via VACUUM INTO + cópia de
/// WALs e segmentos (arquivos imutáveis/fsncados ⇒ cópia simples é segura).
/// O destino vira um banco `nsdb` válido e independente.
pub fn backup_db(db: &Path, dest: &Path) -> Result<HashMap<String, String>> {
    use std::io::Write;
    if dest.exists() {
        anyhow::bail!("destino de backup já existe: {}", dest.display());
    }
    std::fs::create_dir_all(dest).context("criar diretório de backup")?;
    let catalog = Catalog::open(db).context("abrir catálogo origem")?;
    catalog.backup_to(&dest.join("catalog.sqlite"))?;
    drop(catalog);
    for sub in ["wal", "segments"] {
        let src = db.join(sub);
        let dst = dest.join(sub);
        std::fs::create_dir_all(&dst)?;
        if let Ok(entries) = std::fs::read_dir(&src) {
            for e in entries.flatten() {
                let p = e.path();
                // arquivos temporários do SQLite não fazem parte do backup
                let name = p.file_name().unwrap().to_string_lossy().into_owned();
                if name.ends_with("-wal") || name.ends_with("-shm") || name.ends_with("-journal") {
                    continue;
                }
                let mut f = std::fs::File::create(dst.join(&name))?;
                let mut bytes = std::fs::read(&p)?;
                f.write_all(&bytes)?;
                f.sync_all()?;
                bytes.clear();
            }
        }
    }
    // caminhos de segmento no catálogo são relativos → backup é auto-contido
    Ok(verify_db(dest)?)
}

pub fn recover_db(db: &Path) -> Result<Vec<(String, u64)>> {
    let mut out = Vec::new();
    if let Ok(entries) = std::fs::read_dir(wal_dir(db)) {
        for e in entries.flatten() {
            let p = e.path();
            if p.extension().map(|x| x == "wal").unwrap_or(false) {
                let removed = recover_wal(&p)?;
                out.push((p.file_name().unwrap().to_string_lossy().into_owned(), removed));
            }
        }
    }
    Ok(out)
}

// ---------------- Onda 3: SessionWriter assíncrono, read_signal, import/export, compact ----------------

#[allow(dead_code)]
struct FlushTask {
    seq: u64,
    chunk: SignalChunk,
    clock: ClockSync,
}

/// Escritor de sessão embutido com **flush assíncrono em background** e acesso
/// direto ao `RingBuffer` para closed-loop no mesmo processo (Onda 3).
#[allow(dead_code)]
pub struct SessionWriter {
    session_id: String,
    subject_id: String,
    channel_names: Vec<String>,
    sample_rate_hz: f64,
    flush_samples: usize,
    wal: neuralsgbd_storage::AnyWalWriter,
    ring: std::sync::Arc<RingBuffer>,
    flush_tx: Option<std::sync::mpsc::SyncSender<FlushTask>>,
    flush_handle: Option<std::thread::JoinHandle<Result<Vec<SegmentReport>>>>,
    buf_channels: Vec<Vec<i16>>,
    seg_pairs: Vec<(i64, i64)>,
    seg_start_device: Option<i64>,
    seg_start_ingest: Option<i64>,
    seg_seq: u64,
    frames: u64,
    total_samples: u64,
    anchor_ingest: i64,
    started: std::time::Instant,
}

#[allow(dead_code)]
impl SessionWriter {
    #[allow(clippy::too_many_arguments)]
    pub fn open(
        db: &Path,
        session_id: &str,
        subject_id: &str,
        protocol: &str,
        channel_names: &[String],
        sample_rate_hz: f64,
        flush_seconds: usize,
        wal_sync_every_frames: usize,
    ) -> Result<Self> {
        if channel_names.is_empty() {
            anyhow::bail!("SessionWriter exige ao menos 1 canal");
        }
        std::fs::create_dir_all(wal_dir(db))?;
        std::fs::create_dir_all(seg_dir(db))?;
        let catalog = Catalog::open(db).context("abrir catálogo")?;
        let nch = channel_names.len();
        let rig_id = format!("stream-{nch}ch");
        catalog.upsert_subject(subject_id, subject_id, protocol)?;
        catalog.upsert_rig(&rig_id, &format!("Stream {nch}ch"), "{}")?;
        let electrodes: Vec<(&str, f64, f64, f64, &str)> = channel_names
            .iter()
            .map(|n| (n.as_str(), 0.0, 0.0, 0.0, "stream"))
            .collect();
        catalog.add_electrodes_batch(&rig_id, &electrodes)?;
        let anchor_ingest = unix_now_ns();
        let clock_hint = ClockSync::new(0, anchor_ingest);
        catalog.create_session(
            &SessionRow {
                session_id: session_id.to_string(),
                subject_id: subject_id.to_string(),
                rig_id,
                protocol: protocol.to_string(),
                started_at: String::new(),
                sample_rate_hz,
            },
            &serde_json::to_string(&clock_hint)?,
        )?;
        drop(catalog);

        let wal_path = wal_dir(db).join(format!("{session_id}.wal"));
        let wal = neuralsgbd_storage::AnyWalWriter::open(&wal_path, wal_sync_every_frames, false)
            .context("abrir WAL")?;
        let ring = LiveHub::global().ring_for(session_id);
        let (tx, rx) = std::sync::mpsc::sync_channel::<FlushTask>(4);
        let db_bg = db.to_path_buf();
        let sess_bg = session_id.to_string();
        let handle = std::thread::spawn(move || -> Result<Vec<SegmentReport>> {
            let cat = Catalog::open(&db_bg).context("abrir catálogo no flusher")?;
            let mut reports = Vec::new();
            for task in rx {
                let file_name = format!(
                    "{}_{:06}_{}.nsg",
                    sess_bg, task.seq, task.chunk.start_device_ts_ns
                );
                let rel = format!("segments/{file_name}");
                let info = write_segment(
                    seg_dir(&db_bg).join(&file_name),
                    task.seq,
                    &task.chunk,
                    task.clock,
                )?;
                let len = task.chunk.n_samples_per_channel();
                cat.record_segment(
                    &format!("seg-{sess_bg}-{}-shard0", task.seq),
                    &sess_bg,
                    &rel,
                    task.seq,
                    task.chunk.start_device_ts_ns,
                    task.chunk.end_device_ts_ns,
                    task.chunk.n_channels(),
                    len,
                    info.bytes_raw,
                    info.bytes_compressed,
                    &serde_json::to_string(&info.header)?,
                )?;
                reports.push(SegmentReport {
                    seq: task.seq,
                    file_name,
                    samples_per_channel: len,
                    bytes_raw: info.bytes_raw,
                    bytes_compressed: info.bytes_compressed,
                    compression_ratio: info.compression_ratio(),
                });
            }
            Ok(reports)
        });

        Ok(Self {
            session_id: session_id.to_string(),
            subject_id: subject_id.to_string(),
            channel_names: channel_names.to_vec(),
            sample_rate_hz,
            flush_samples: ((sample_rate_hz * flush_seconds.max(1) as f64) as usize).max(1),
            wal,
            ring,
            flush_tx: Some(tx),
            flush_handle: Some(handle),
            buf_channels: vec![Vec::new(); nch],
            seg_pairs: Vec::new(),
            seg_start_device: None,
            seg_start_ingest: None,
            seg_seq: 0,
            frames: 0,
            total_samples: 0,
            anchor_ingest,
            started: std::time::Instant::now(),
        })
    }

    /// Handle compartilhado do `RingBuffer` para consumidores closed-loop no mesmo processo.
    pub fn ring(&self) -> std::sync::Arc<RingBuffer> {
        self.ring.clone()
    }

    /// Insere um bloco `channel-major` (`n_channels × n_samples`) no hot path
    /// (RingBuffer + WAL) e despacha flushes completos em background.
    pub fn append_samples(&mut self, device_ts_ns: i64, channel_major_i16: &[i16]) -> Result<()> {
        let nch = self.channel_names.len();
        if channel_major_i16.is_empty() {
            return Ok(());
        }
        if channel_major_i16.len() % nch != 0 {
            anyhow::bail!(
                "comprimento {} não é múltiplo de {nch} canais",
                channel_major_i16.len()
            );
        }
        let ns = channel_major_i16.len() / nch;
        let ingest_ts = unix_now_ns();
        let frame = Frame::new(
            self.frames,
            device_ts_ns,
            ingest_ts,
            nch as u16,
            ns as u16,
            channel_major_i16.to_vec(),
        )?;
        self.wal.append(&frame).context("WAL append")?;
        self.ring.push(frame);
        self.frames += 1;
        if self.seg_start_device.is_none() {
            self.seg_start_device = Some(device_ts_ns);
            self.seg_start_ingest = Some(ingest_ts);
        }
        self.seg_pairs.push((device_ts_ns, ingest_ts));
        for c in 0..nch {
            self.buf_channels[c].extend_from_slice(&channel_major_i16[c * ns..(c + 1) * ns]);
        }
        self.total_samples += ns as u64;
        if self.buf_channels[0].len() >= self.flush_samples {
            self.dispatch_flush()?;
        }
        Ok(())
    }

    fn dispatch_flush(&mut self) -> Result<()> {
        let len = self.buf_channels.first().map(|c| c.len()).unwrap_or(0);
        if len == 0 {
            return Ok(());
        }
        let clock = ClockSync::estimate(&self.seg_pairs).unwrap_or(ClockSync::new(
            self.seg_pairs.first().map(|p| p.0).unwrap_or(0),
            self.seg_pairs.first().map(|p| p.1).unwrap_or(self.anchor_ingest),
        ));
        let start_dev = self.seg_start_device.unwrap_or(0);
        let mut data = Vec::with_capacity(self.channel_names.len() * len);
        for ch in &self.buf_channels {
            data.extend_from_slice(ch);
        }
        let chunk = SignalChunk {
            session_id: self.session_id.clone(),
            channel_names: self.channel_names.clone(),
            missing_channels: Vec::new(),
            channel_scales: Vec::new(),
            channel_offsets: Vec::new(),
            shard_index: 0,
            shard_count: 1,
            sample_rate_hz: self.sample_rate_hz,
            start_device_ts_ns: start_dev,
            start_ingest_ts_ns: self.seg_start_ingest.unwrap_or(self.anchor_ingest),
            end_device_ts_ns: start_dev + (len as f64 * 1e9 / self.sample_rate_hz) as i64,
            data,
        };
        let task = FlushTask { seq: self.seg_seq, chunk, clock };
        self.seg_seq += 1;
        for ch in &mut self.buf_channels {
            ch.clear();
        }
        self.seg_pairs.clear();
        self.seg_start_device = None;
        self.seg_start_ingest = None;
        if let Some(ref tx) = self.flush_tx {
            tx.send(task).map_err(|_| anyhow::anyhow!("thread de flush encerrou prematuramente"))?;
        }
        Ok(())
    }

    /// Finaliza a sessão: despacha o resto do buffer, aguarda todos os flushes
    /// em background e sincroniza o WAL.
    pub fn finish(mut self) -> Result<RecordReport> {
        self.dispatch_flush()?;
        self.wal.sync()?;
        let wal_bytes = self.wal.bytes_written();
        self.flush_tx.take();
        let segments = match self.flush_handle.take() {
            Some(h) => h.join().map_err(|_| anyhow::anyhow!("panic na thread de flush"))??,
            None => Vec::new(),
        };
        Ok(RecordReport {
            session_id: self.session_id,
            subject_id: self.subject_id,
            device: "SessionWriter (async flush)".into(),
            channels: self.channel_names.len(),
            channel_names: self.channel_names,
            sample_rate_hz: self.sample_rate_hz,
            frames: self.frames,
            samples_per_channel: self.total_samples,
            seconds: self.total_samples as f64 / self.sample_rate_hz,
            wal_bytes,
            ring_dropped_frames: self.ring.dropped(),
            segments,
            elapsed_ms: self.started.elapsed().as_millis(),
        })
    }
}

/// Ingere uma matriz 2D `f32` (`n_channels × n_samples`, channel-major em µV/mV)
/// preservando precisão física via `scale_uv`/`offset_uv` por canal no `.nsg`.
#[allow(clippy::too_many_arguments, dead_code)]
pub fn ingest_array_f32(
    db: &Path,
    session_id: &str,
    subject_id: &str,
    protocol: &str,
    channel_names: &[String],
    sample_rate_hz: f64,
    data_f32: &[f32],
    flush_seconds: usize,
) -> Result<IngestReport> {
    let t0 = std::time::Instant::now();
    let nch = channel_names.len();
    if nch == 0 || data_f32.len() % nch != 0 {
        anyhow::bail!("array inválido: {} valores para {nch} canais", data_f32.len());
    }
    let total = data_f32.len() / nch;
    std::fs::create_dir_all(wal_dir(db))?;
    std::fs::create_dir_all(seg_dir(db))?;
    let catalog = Catalog::open(db).context("abrir catálogo")?;
    let rig_id = format!("array-{nch}ch");
    catalog.upsert_subject(subject_id, subject_id, protocol)?;
    catalog.upsert_rig(&rig_id, &format!("Array {nch}ch (scaled)"), "{}")?;
    let electrodes: Vec<(&str, f64, f64, f64, &str)> = channel_names
        .iter()
        .map(|n| (n.as_str(), 0.0, 0.0, 0.0, "array"))
        .collect();
    catalog.add_electrodes_batch(&rig_id, &electrodes)?;
    let clock = ClockSync::new(0, unix_now_ns());
    catalog.create_session(
        &SessionRow {
            session_id: session_id.to_string(),
            subject_id: subject_id.to_string(),
            rig_id,
            protocol: protocol.to_string(),
            started_at: String::new(),
            sample_rate_hz,
        },
        &serde_json::to_string(&clock)?,
    )?;

    // Quantiza cada canal preservando toda a resolução de 16 bits + escala física.
    let mut channels_q: Vec<Vec<i16>> = Vec::with_capacity(nch);
    let mut scales: Vec<f32> = Vec::with_capacity(nch);
    let mut offsets: Vec<f32> = Vec::with_capacity(nch);
    for c in 0..nch {
        let (q, sc, off) = quantize_channel_f32(&data_f32[c * total..(c + 1) * total]);
        channels_q.push(q);
        scales.push(sc);
        offsets.push(off);
    }

    let wal_path = wal_dir(db).join(format!("{session_id}.wal"));
    let mut wal = neuralsgbd_storage::AnyWalWriter::open(&wal_path, 16, false)?;
    let frame_samples = 256usize;
    let mut seq = 0u64;
    let mut start = 0usize;
    while start < total {
        let ns = frame_samples.min(total - start);
        let mut fdata = Vec::with_capacity(nch * ns);
        for ch in &channels_q {
            fdata.extend_from_slice(&ch[start..start + ns]);
        }
        let dev_ts = (start as f64 * 1e9 / sample_rate_hz) as i64;
        let frame = Frame::new(seq, dev_ts, clock.device_to_ingest(dev_ts), nch as u16, ns as u16, fdata)?;
        wal.append(&frame)?;
        seq += 1;
        start += ns;
    }
    wal.sync()?;
    let wal_bytes = wal.bytes_written();
    drop(wal);

    let flush_samples = ((sample_rate_hz * flush_seconds.max(1) as f64) as usize).max(1);
    let mut reports = Vec::new();
    let mut seg_seq = 0u64;
    let mut off = 0usize;
    let dt = 1e9 / sample_rate_hz;
    while off < total {
        let len = flush_samples.min(total - off);
        let mut data = Vec::with_capacity(nch * len);
        for ch in &channels_q {
            data.extend_from_slice(&ch[off..off + len]);
        }
        let chunk = SignalChunk {
            session_id: session_id.to_string(),
            channel_names: channel_names.to_vec(),
            missing_channels: Vec::new(),
            channel_scales: scales.clone(),
            channel_offsets: offsets.clone(),
            shard_index: 0,
            shard_count: 1,
            sample_rate_hz,
            start_device_ts_ns: (off as f64 * dt) as i64,
            start_ingest_ts_ns: clock.device_to_ingest((off as f64 * dt) as i64),
            end_device_ts_ns: ((off + len) as f64 * dt) as i64,
            data,
        };
        let file_name = format!("{}_{:06}_{}.nsg", session_id, seg_seq, chunk.start_device_ts_ns);
        let info = write_segment(seg_dir(db).join(&file_name), seg_seq, &chunk, clock)?;
        catalog.record_segment(
            &format!("seg-{session_id}-{seg_seq}-shard0"),
            session_id,
            &format!("segments/{file_name}"),
            seg_seq,
            chunk.start_device_ts_ns,
            chunk.end_device_ts_ns,
            nch,
            len,
            info.bytes_raw,
            info.bytes_compressed,
            &serde_json::to_string(&info.header)?,
        )?;
        reports.push(SegmentReport {
            seq: seg_seq,
            file_name,
            samples_per_channel: len,
            bytes_raw: info.bytes_raw,
            bytes_compressed: info.bytes_compressed,
            compression_ratio: info.compression_ratio(),
        });
        seg_seq += 1;
        off += len;
    }

    let elapsed = t0.elapsed();
    let raw_bytes = nch * total * 2;
    Ok(IngestReport {
        session_id: session_id.to_string(),
        subject_id: subject_id.to_string(),
        channels: nch,
        sample_rate_hz: sample_rate_hz as usize,
        seconds: (total as f64 / sample_rate_hz).ceil() as usize,
        frames: seq,
        samples_per_channel: total,
        raw_bytes,
        wal_bytes,
        elapsed_ms: elapsed.as_millis(),
        throughput_mb_s: raw_bytes as f64 / elapsed.as_secs_f64().max(1e-9) / 1e6,
        clock_drift_ppm: clock.drift_ppm,
        segments: reports,
    })
}

#[derive(Debug, Clone)]
#[allow(dead_code)]
pub struct ReadSignalResult {
    pub session_id: String,
    pub channel_names: Vec<String>,
    pub sample_rate_hz: f64,
    pub start_device_ts_ns: i64,
    pub n_samples: usize,
    /// Valores físicos em µV (`f32`), channel-major `[n_channels × n_samples]`.
    pub data_uv: Vec<f32>,
}

/// Lê sinal físico (`f32` em µV com `scale_uv`/`offset_uv` aplicados) de uma
/// sessão, com filtro opcional de canais e janela temporal `[start_s, end_s]`.
/// Descomprime apenas os segmentos e blocos estritamente necessários.
pub fn read_signal(
    db: &Path,
    session_id: &str,
    channels: Option<&[String]>,
    start_s: Option<f64>,
    end_s: Option<f64>,
) -> Result<ReadSignalResult> {
    let catalog = Catalog::open(db).context("abrir catálogo")?;
    let segments = catalog.list_segments(Some(session_id))?;
    if segments.is_empty() {
        anyhow::bail!("sessão {session_id} sem segmentos");
    }
    let origin_ts = segments[0].start_device_ts_ns;
    let min_ts = start_s.map(|s| origin_ts + (s * 1e9) as i64);
    let max_ts = end_s.map(|s| origin_ts + (s * 1e9) as i64);

    let mut per_channel: Vec<Vec<f32>> = Vec::new();
    let mut out_names: Vec<String> = Vec::new();
    let mut rate = 0.0f64;
    let mut first_ts: Option<i64> = None;

    for seg in &segments {
        if let Some(mn) = min_ts {
            if seg.end_device_ts_ns < mn {
                continue;
            }
        }
        if let Some(mx) = max_ts {
            if seg.start_device_ts_ns > mx {
                continue;
            }
        }
        let reader = SegmentReader::open(resolve_segment_path(db, &seg.path))?;
        rate = reader.header.sample_rate_hz;
        let ns = reader.header.n_samples_per_channel;
        let dt = 1e9 / rate;
        let s_lo = min_ts
            .map(|mn| {
                if mn <= reader.header.start_device_ts_ns {
                    0
                } else {
                    (((mn - reader.header.start_device_ts_ns) as f64 / dt).floor() as usize).min(ns)
                }
            })
            .unwrap_or(0);
        let s_hi = max_ts
            .map(|mx| {
                if mx >= reader.header.end_device_ts_ns {
                    ns
                } else {
                    (((mx - reader.header.start_device_ts_ns) as f64 / dt).ceil() as usize).min(ns)
                }
            })
            .unwrap_or(ns);
        if s_lo >= s_hi {
            continue;
        }
        if first_ts.is_none() {
            first_ts = Some(reader.header.start_device_ts_ns + (s_lo as f64 * dt) as i64);
        }

        let wanted_idxs: Vec<usize> = match channels {
            Some(wanted) => wanted
                .iter()
                .filter_map(|w| reader.header.channel_names.iter().position(|n| n == w))
                .collect(),
            None => (0..reader.header.channel_names.len()).collect(),
        };
        if out_names.is_empty() {
            out_names = wanted_idxs
                .iter()
                .map(|&ci| reader.header.channel_names[ci].clone())
                .collect();
            per_channel = vec![Vec::new(); out_names.len()];
        }
        for (out_i, &ci) in wanted_idxs.iter().enumerate() {
            let raw = reader.read_channel(ci)?;
            let sc = reader.header.channel_scales.get(ci).copied().filter(|&s| s > 0.0).unwrap_or(1.0);
            let off = reader.header.channel_offsets.get(ci).copied().unwrap_or(0.0);
            per_channel[out_i].extend(raw[s_lo..s_hi].iter().map(|&v| v as f32 * sc + off));
        }
    }

    let n_samples = per_channel.first().map(|c| c.len()).unwrap_or(0);
    let mut data_uv = Vec::with_capacity(out_names.len() * n_samples);
    for ch in per_channel {
        data_uv.extend_from_slice(&ch);
    }
    Ok(ReadSignalResult {
        session_id: session_id.to_string(),
        channel_names: out_names,
        sample_rate_hz: rate,
        start_device_ts_ns: first_ts.unwrap_or(origin_ts),
        n_samples,
        data_uv,
    })
}

#[derive(Debug, Serialize)]
pub struct MultiSignalView {
    pub session_id: String,
    pub segment_seq: u64,
    pub file_name: String,
    pub all_channel_names: Vec<String>,
    pub selected_channels: Vec<String>,
    pub sample_rate_hz: f64,
    pub start_device_ts_ns: i64,
    pub original_samples: usize,
    pub stride: usize,
    pub car_applied: bool,
    /// Séries por canal selecionado (já em µV `f32`, subamostradas por `stride`).
    pub series: Vec<Vec<f32>>,
}

/// Visualização multi-canal de um segmento com toggle opcional de CAR (UI web).
pub fn signal_view_multi(
    db: &Path,
    session_id: &str,
    segment_seq: u64,
    channel_indices: &[usize],
    max_points: usize,
    car: bool,
) -> Result<MultiSignalView> {
    let catalog = Catalog::open(db).context("abrir catálogo")?;
    let segments = catalog.list_segments(Some(session_id))?;
    let seg = segments
        .iter()
        .find(|s| s.seq == segment_seq as i64)
        .with_context(|| format!("segmento seq={segment_seq} da sessão {session_id} não encontrado"))?;
    let reader = SegmentReader::open(resolve_segment_path(db, &seg.path))?;
    let nch_total = reader.header.channel_names.len();
    let ns = reader.header.n_samples_per_channel;
    let stride = (ns / max_points.max(1)).max(1);
    let chosen: Vec<usize> = if channel_indices.is_empty() {
        vec![0]
    } else {
        channel_indices.iter().copied().filter(|&i| i < nch_total).collect()
    };
    let selected_channels: Vec<String> = chosen
        .iter()
        .map(|&i| reader.header.channel_names[i].clone())
        .collect();
    let series: Vec<Vec<f32>> = if car {
        let chunk = reader.read_chunk()?;
        let exclude: Vec<bool> = chunk
            .channel_names
            .iter()
            .map(|n| n.starts_with("EOG"))
            .collect();
        let car_data = re_reference_car(&chunk.data, chunk.n_channels(), ns, &exclude);
        chosen
            .iter()
            .map(|&ci| {
                let sc = reader.header.channel_scales.get(ci).copied().filter(|&s| s > 0.0).unwrap_or(1.0);
                car_data[ci * ns..(ci + 1) * ns]
                    .iter()
                    .step_by(stride)
                    .map(|&v| v * sc)
                    .collect()
            })
            .collect()
    } else {
        let mut out = Vec::with_capacity(chosen.len());
        for &ci in &chosen {
            let raw = reader.read_channel(ci)?;
            let sc = reader.header.channel_scales.get(ci).copied().filter(|&s| s > 0.0).unwrap_or(1.0);
            let off = reader.header.channel_offsets.get(ci).copied().unwrap_or(0.0);
            out.push(raw.iter().step_by(stride).map(|&v| v as f32 * sc + off).collect());
        }
        out
    };
    Ok(MultiSignalView {
        session_id: session_id.to_string(),
        segment_seq,
        file_name: seg.file_name.clone(),
        all_channel_names: reader.header.channel_names.clone(),
        selected_channels,
        sample_rate_hz: reader.header.sample_rate_hz,
        start_device_ts_ns: reader.header.start_device_ts_ns,
        original_samples: ns,
        stride,
        car_applied: car,
        series,
    })
}

/// Importação unificada com auto-detecção pelo tipo de arquivo/diretório
/// (`.edf`, `.bdf`, `.csv`, ou diretório Zarr v2 contendo `.zarray`).
pub fn import_auto(
    db: &Path,
    source: &Path,
    session_id: &str,
    subject_id: &str,
    protocol: &str,
    rate_hint: Option<f64>,
    flush_seconds: usize,
) -> Result<serde_json::Value> {
    if source.is_dir() && source.join(".zarray").exists() {
        let rate = rate_hint.unwrap_or(1000.0);
        let r = import_zarr(db, source, session_id, subject_id, protocol, rate, flush_seconds)?;
        return Ok(serde_json::to_value(r)?);
    }
    let ext = source
        .extension()
        .and_then(|e| e.to_str())
        .map(|s| s.to_ascii_lowercase())
        .unwrap_or_default();
    match ext.as_str() {
        "edf" | "bdf" => {
            let r = import_edf(db, source, session_id, subject_id, protocol, flush_seconds)?;
            Ok(serde_json::to_value(r)?)
        }
        "csv" | "tsv" => {
            let rate = rate_hint.unwrap_or(250.0);
            let mut src = neuralsgbd_connectors::CsvSource::open(source, rate, 256)
                .with_context(|| format!("abrir CSV {}", source.display()))?;
            let r = record_from_source(db, session_id, subject_id, protocol, &mut src, flush_seconds, 0.0, false)?;
            Ok(serde_json::to_value(r)?)
        }
        other => anyhow::bail!(
            "formato não reconhecido para '{}' (extensão '.{other}'; suportados: .edf, .bdf, .csv, diretório Zarr)",
            source.display()
        ),
    }
}

#[derive(Debug, Serialize)]
pub struct ExportReport {
    pub session_id: String,
    pub path: String,
    pub format: String,
    pub channels: usize,
    pub samples_per_channel: usize,
    pub bytes_written: u64,
}

/// Exporta uma sessão (ou recorte de canais/tempo) para `.csv` ou `.npy`
/// (NumPy v1.0 2D float32 `[n_channels, n_samples]`, carregável via `np.load`).
pub fn export_signal(
    db: &Path,
    session_id: &str,
    dest: &Path,
    channels: Option<&[String]>,
    start_s: Option<f64>,
    end_s: Option<f64>,
) -> Result<ExportReport> {
    use std::io::Write;
    let sig = read_signal(db, session_id, channels, start_s, end_s)?;
    let nch = sig.channel_names.len();
    let ns = sig.n_samples;
    if let Some(parent) = dest.parent() {
        if !parent.as_os_str().is_empty() {
            std::fs::create_dir_all(parent)?;
        }
    }
    let ext = dest
        .extension()
        .and_then(|e| e.to_str())
        .map(|s| s.to_ascii_lowercase())
        .unwrap_or_else(|| "csv".into());

    let format = match ext.as_str() {
        "npy" => {
            // Formato NumPy NPY v1.0: magic + ver + header_len(u16) + dict ASCII alinhado a 64B + f32 LE
            let dict = format!(
                "{{'descr': '<f4', 'fortran_order': False, 'shape': ({nch}, {ns}), }}"
            );
            let preamble = 10usize;
            let pad = (64 - ((preamble + dict.len() + 1) % 64)) % 64;
            let mut hdr = dict.into_bytes();
            hdr.resize(hdr.len() + pad, b' ');
            hdr.push(b'\n');
            let mut f = std::io::BufWriter::new(std::fs::File::create(dest)?);
            f.write_all(b"\x93NUMPY\x01\x00")?;
            f.write_all(&(hdr.len() as u16).to_le_bytes())?;
            f.write_all(&hdr)?;
            #[cfg(target_endian = "little")]
            {
                let raw = unsafe {
                    std::slice::from_raw_parts(sig.data_uv.as_ptr() as *const u8, sig.data_uv.len() * 4)
                };
                f.write_all(raw)?;
            }
            #[cfg(not(target_endian = "little"))]
            {
                for &v in &sig.data_uv {
                    f.write_all(&v.to_le_bytes())?;
                }
            }
            f.flush()?;
            "npy"
        }
        _ => {
            let mut f = std::io::BufWriter::new(std::fs::File::create(dest)?);
            writeln!(f, "{}", sig.channel_names.join(","))?;
            for s in 0..ns {
                for c in 0..nch {
                    if c > 0 {
                        f.write_all(b",")?;
                    }
                    write!(f, "{:.4}", sig.data_uv[c * ns + s])?;
                }
                f.write_all(b"\n")?;
            }
            f.flush()?;
            "csv"
        }
    };
    let bytes_written = std::fs::metadata(dest)?.len();
    Ok(ExportReport {
        session_id: session_id.to_string(),
        path: dest.display().to_string(),
        format: format.to_string(),
        channels: nch,
        samples_per_channel: ns,
        bytes_written,
    })
}

#[derive(Debug, Serialize)]
pub struct CompactReport {
    pub wals_removed: usize,
    pub bytes_reclaimed: u64,
    pub wals_kept: usize,
}

/// Remove com segurança arquivos `.wal` de sessões cujos segmentos já estão
/// persistidos e verificados no disco (recupera ~50% de espaço após flush).
pub fn compact_wals(db: &Path) -> Result<CompactReport> {
    let catalog = Catalog::open(db).context("abrir catálogo")?;
    let mut removed = 0usize;
    let mut kept = 0usize;
    let mut reclaimed = 0u64;
    if let Ok(entries) = std::fs::read_dir(wal_dir(db)) {
        for e in entries.flatten() {
            let p = e.path();
            if p.extension().and_then(|x| x.to_str()) != Some("wal") {
                continue;
            }
            let Some(session_id) = p.file_stem().and_then(|s| s.to_str()) else {
                kept += 1;
                continue;
            };
            let segs = catalog.list_segments(Some(session_id))?;
            if segs.is_empty() {
                kept += 1;
                continue;
            }
            // Confirma que todos os segmentos da sessão existem e passam CRC antes de remover o WAL.
            let all_ok = segs.iter().all(|s| {
                SegmentReader::open(resolve_segment_path(db, &s.path))
                    .and_then(|r| r.verify())
                    .is_ok()
            });
            if all_ok {
                let sz = std::fs::metadata(&p).map(|m| m.len()).unwrap_or(0);
                std::fs::remove_file(&p)?;
                removed += 1;
                reclaimed += sz;
            } else {
                kept += 1;
            }
        }
    }
    Ok(CompactReport { wals_removed: removed, bytes_reclaimed: reclaimed, wals_kept: kept })
}

// ---------------- v0.4.0: Neuralink N1 + Blindsight + Multi-taxa + HNSW Cross-Subject ----------------

#[derive(Debug, Serialize)]
pub struct StimSafetyJson {
    pub charge_phase1_nc: f64,
    pub net_charge_nc: f64,
    pub charge_density_uc_cm2: f64,
    pub shannon_k: f64,
    pub charge_balanced: bool,
    pub safe_shannon: bool,
}

pub fn evaluate_stim_safety(
    phase1_ua: f64,
    phase1_us: f64,
    phase2_ua: f64,
    phase2_us: f64,
    electrode_area_um2: f64,
) -> StimSafetyJson {
    let r = neuralsgbd_dsp::evaluate_biphasic_pulse(
        phase1_ua, phase1_us, phase2_ua, phase2_us, electrode_area_um2,
    );
    StimSafetyJson {
        charge_phase1_nc: r.charge_phase1_nc,
        net_charge_nc: r.net_charge_nc,
        charge_density_uc_cm2: r.charge_density_uc_cm2,
        shannon_k: r.shannon_k,
        charge_balanced: r.charge_balanced,
        safe_shannon: r.safe_shannon,
    }
}

pub fn record_electrode_health(
    db: &Path,
    rig_id: &str,
    channel_name: &str,
    impedance_kohm: Option<f64>,
    snr_db: Option<f64>,
    status: &str,
) -> Result<neuralsgbd_catalog::ElectrodeHealthRow> {
    let catalog = Catalog::open(db)?;
    catalog.upsert_rig(rig_id, rig_id, "{}")?;
    let row = neuralsgbd_catalog::ElectrodeHealthRow {
        health_id: format!("eh-{rig_id}-{channel_name}-{}", nanos_now()),
        rig_id: rig_id.to_string(),
        channel_name: channel_name.to_string(),
        measured_at: String::new(),
        impedance_kohm,
        snr_db,
        status: status.to_string(),
    };
    catalog.add_electrode_health(&row)?;
    Ok(row)
}

pub fn add_telemetry(
    db: &Path,
    session_id: &str,
    offset_s: f64,
    temp_c: Option<f64>,
    battery_pct: Option<f64>,
    ble_packet_loss: Option<f64>,
    charging_state: &str,
) -> Result<neuralsgbd_catalog::DeviceTelemetryRow> {
    let (origin, clock) = session_origin(db, session_id)?;
    let dev = origin + (offset_s * 1e9) as i64;
    let row = neuralsgbd_catalog::DeviceTelemetryRow {
        telemetry_id: format!("tel-{session_id}-{}", nanos_now()),
        session_id: session_id.to_string(),
        device_ts_ns: dev,
        ingest_ts_ns: clock.device_to_ingest(dev),
        temp_c,
        battery_pct,
        ble_packet_loss,
        charging_state: charging_state.to_string(),
    };
    Catalog::open(db)?.add_telemetry(&row)?;
    Ok(row)
}

#[allow(clippy::too_many_arguments)]
pub fn calibrate_phosphene(
    db: &Path,
    rig_id: &str,
    channel_name: &str,
    azimuth_deg: f64,
    elevation_deg: f64,
    size_deg: f64,
    threshold_ua: f64,
    saturation_ua: Option<f64>,
    color_hint: &str,
    supersedes_id: Option<&str>,
) -> Result<neuralsgbd_catalog::PhospheneRow> {
    let catalog = Catalog::open(db)?;
    catalog.upsert_rig(rig_id, rig_id, "{}")?;
    let mut row = neuralsgbd_catalog::PhospheneRow {
        map_id: format!("ph-{rig_id}-{channel_name}-{}", nanos_now()),
        rig_id: rig_id.to_string(),
        channel_name: channel_name.to_string(),
        azimuth_deg,
        elevation_deg,
        size_deg,
        threshold_ua,
        saturation_ua,
        color_hint: color_hint.to_string(),
        version: 0,
        supersedes_id: supersedes_id.map(|s| s.to_string()),
        created_at: String::new(),
    };
    row.version = catalog.add_phosphene(&row)?;
    Ok(row)
}

#[allow(clippy::too_many_arguments)]
pub fn add_psychophysics_trial(
    db: &Path,
    session_id: &str,
    offset_s: f64,
    task_type: &str,
    stimulus_json: &str,
    response_json: &str,
    correct: Option<bool>,
    reaction_time_ms: Option<f64>,
    bps: Option<f64>,
    phosphene_map_version: Option<i64>,
    decoder_id: Option<&str>,
) -> Result<neuralsgbd_catalog::PsychophysicsTrialRow> {
    let (origin, clock) = session_origin(db, session_id)?;
    let dev = origin + (offset_s * 1e9) as i64;
    let row = neuralsgbd_catalog::PsychophysicsTrialRow {
        trial_id: format!("tr-{session_id}-{}", nanos_now()),
        session_id: session_id.to_string(),
        device_ts_ns: dev,
        ingest_ts_ns: clock.device_to_ingest(dev),
        task_type: task_type.to_string(),
        stimulus_json: stimulus_json.to_string(),
        response_json: response_json.to_string(),
        correct,
        reaction_time_ms,
        bps,
        phosphene_map_version,
        decoder_id: decoder_id.map(|s| s.to_string()),
    };
    Catalog::open(db)?.add_psychophysics_trial(&row)?;
    Ok(row)
}

pub fn add_session_stream(
    db: &Path,
    session_id: &str,
    name: &str,
    modality: &str,
    sample_rate_hz: f64,
    n_channels: usize,
    metadata_json: &str,
) -> Result<neuralsgbd_catalog::StreamRow> {
    let row = neuralsgbd_catalog::StreamRow {
        stream_id: format!("st-{session_id}-{name}"),
        session_id: session_id.to_string(),
        name: name.to_string(),
        modality: modality.to_string(),
        sample_rate_hz,
        n_channels: n_channels as i64,
        metadata_json: metadata_json.to_string(),
    };
    Catalog::open(db)?.add_stream(&row)?;
    Ok(row)
}

#[allow(clippy::too_many_arguments, dead_code)]
pub fn write_spike_segment(
    db: &Path,
    session_id: &str,
    seq: u64,
    start_device_ts_ns: i64,
    end_device_ts_ns: i64,
    snippet_len: usize,
    channel_names: &[String],
    channels: &[neuralsgbd_storage::ChannelSpikes],
) -> Result<neuralsgbd_catalog::EventSegmentRow> {
    std::fs::create_dir_all(seg_dir(db))?;
    let hdr = neuralsgbd_storage::NseHeader {
        version: neuralsgbd_storage::nse::NSE_VERSION,
        session_id: session_id.to_string(),
        seq,
        start_device_ts_ns,
        end_device_ts_ns,
        snippet_len,
        channel_names: channel_names.to_vec(),
    };
    let file_name = format!("{session_id}_{seq:06}_{start_device_ts_ns}.nse");
    let rel = format!("segments/{file_name}");
    let info = neuralsgbd_storage::write_nse(seg_dir(db).join(&file_name), &hdr, channels)?;
    let row = neuralsgbd_catalog::EventSegmentRow {
        segment_id: format!("nse-{session_id}-{seq}"),
        session_id: session_id.to_string(),
        kind: "nse".into(),
        path: rel,
        seq: seq as i64,
        start_device_ts_ns,
        end_device_ts_ns,
        item_count: info.total_spikes as i64,
        max_shannon_k: None,
        any_unsafe: false,
        bytes_raw: info.bytes_raw as i64,
        bytes_compressed: info.bytes_compressed as i64,
    };
    Catalog::open(db)?.record_event_segment(&row)?;
    Ok(row)
}

#[allow(dead_code)]
pub fn write_stim_segment(
    db: &Path,
    session_id: &str,
    seq: u64,
    phosphene_map_version: i64,
    electrode_area_um2: f64,
    frames: &[neuralsgbd_storage::StimFrame],
) -> Result<neuralsgbd_catalog::EventSegmentRow> {
    std::fs::create_dir_all(seg_dir(db))?;
    let start_ts = frames.first().map(|f| f.device_ts_ns).unwrap_or(0);
    let file_name = format!("{session_id}_{seq:06}_{start_ts}.nss");
    let rel = format!("segments/{file_name}");
    let info = neuralsgbd_storage::write_nss(
        seg_dir(db).join(&file_name),
        session_id,
        seq,
        phosphene_map_version,
        electrode_area_um2,
        frames,
    )?;
    let s = &info.header.safety;
    let row = neuralsgbd_catalog::EventSegmentRow {
        segment_id: format!("nss-{session_id}-{seq}"),
        session_id: session_id.to_string(),
        kind: "nss".into(),
        path: rel,
        seq: seq as i64,
        start_device_ts_ns: info.header.start_device_ts_ns,
        end_device_ts_ns: info.header.end_device_ts_ns,
        item_count: s.total_commands as i64,
        max_shannon_k: Some(s.max_shannon_k),
        any_unsafe: s.any_unbalanced || s.any_shannon_exceeded,
        bytes_raw: info.header.raw_len as i64,
        bytes_compressed: info.header.comp_len as i64,
    };
    Catalog::open(db)?.record_event_segment(&row)?;
    Ok(row)
}

#[derive(Debug, Serialize)]
pub struct CrossSubjectHit {
    pub session_id: String,
    pub subject_id: String,
    pub segment_file: String,
    pub segment_seq: u64,
    pub window_index: usize,
    pub start_sample: usize,
    pub distance: f32,
}

fn rebuild_hnsw_index(
    db: &Path,
    sessions: &[SessionRow],
    fingerprint: &str,
    idx_path: &Path,
) -> Result<neuralsgbd_storage::PersistedWindowIndex> {
    let mut entries = Vec::new();
    for s in sessions {
        let qw = query_windows(db, &s.session_id, 1.0, 1.0, 0.01)?;
        for w in qw.windows {
            entries.push(neuralsgbd_storage::PersistedWindowEntry {
                session_id: s.session_id.clone(),
                subject_id: s.subject_id.clone(),
                segment_file: w.segment_file,
                segment_seq: w.segment_seq,
                window_index: w.window_index,
                start_sample: w.start_sample,
                embedding: neuralsgbd_storage::bandpower_embedding(&w.bandpower_mean),
            });
        }
    }
    let persisted = neuralsgbd_storage::PersistedWindowIndex {
        fingerprint: fingerprint.to_string(),
        entries,
    };
    persisted.save(idx_path)?;
    Ok(persisted)
}

/// Constrói (ou reutiliza do cache em `<db>/indices/windows_hnsw.json` quando o
/// fingerprint do catálogo não mudou) o índice HNSW cross-subject sobre todas as
/// sessões do banco e retorna os `k` vizinhos espectrais mais próximos.
pub fn similar_cross_subject(
    db: &Path,
    ref_session: &str,
    ref_segment_seq: u64,
    ref_window_index: usize,
    k: usize,
) -> Result<Vec<CrossSubjectHit>> {
    let catalog = Catalog::open(db)?;
    let sessions = catalog.list_sessions()?;
    let all_segs = catalog.list_segments(None)?;
    let total_bytes: i64 = all_segs.iter().map(|s| s.bytes_compressed).sum();
    let fingerprint = format!("{}:{}:{total_bytes}", sessions.len(), all_segs.len());
    let idx_path = db.join("indices").join("windows_hnsw.json");

    // Cache hit instantâneo: reutiliza índice persistido se o catálogo não mudou!
    let persisted = if let Ok(cached) = neuralsgbd_storage::PersistedWindowIndex::load(&idx_path) {
        if cached.fingerprint == fingerprint && !cached.entries.is_empty() {
            cached
        } else {
            rebuild_hnsw_index(db, &sessions, &fingerprint, &idx_path)?
        }
    } else {
        rebuild_hnsw_index(db, &sessions, &fingerprint, &idx_path)?
    };

    let ref_entry = persisted
        .entries
        .iter()
        .find(|e| {
            e.session_id == ref_session
                && e.segment_seq == ref_segment_seq
                && e.window_index == ref_window_index
        })
        .with_context(|| {
            format!("janela ref {ref_session} seg#{ref_segment_seq} idx {ref_window_index} não encontrada")
        })?;
    let hits = persisted.search(&ref_entry.embedding, k + 1);
    Ok(hits
        .into_iter()
        .filter(|(e, _)| {
            !(e.session_id == ref_session
                && e.segment_seq == ref_segment_seq
                && e.window_index == ref_window_index)
        })
        .take(k)
        .map(|(e, dist)| CrossSubjectHit {
            session_id: e.session_id.clone(),
            subject_id: e.subject_id.clone(),
            segment_file: e.segment_file.clone(),
            segment_seq: e.segment_seq,
            window_index: e.window_index,
            start_sample: e.start_sample,
            distance: dist,
        })
        .collect())
}

// ---------------- v0.5.0: Arquivo único .nsdb, Backup Incremental, Restore, Retenção ----------------

/// Empacota o banco inteiro em um único arquivo `.nsdb` portátil com CRC32 + Zstd.
pub fn pack_db(db: &Path, out_file: &Path) -> Result<neuralsgbd_storage::ArchiveReport> {
    let tmp_cat = std::env::temp_dir().join(format!(
        "nsdb_pack_cat_{}_{}.sqlite",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0)
    ));
    let catalog = Catalog::open(db).context("abrir catálogo para pack")?;
    catalog.backup_to(&tmp_cat)?;
    let _ = catalog.append_audit(
        "local",
        "admin",
        "ops.pack",
        &out_file.display().to_string(),
        "ok",
        "{}",
    );
    drop(catalog);

    let mut entries: Vec<(String, Vec<u8>)> = Vec::new();
    entries.push(("catalog.sqlite".into(), std::fs::read(&tmp_cat)?));
    let _ = std::fs::remove_file(&tmp_cat);

    for sub in ["wal", "segments", "indices"] {
        let dir = db.join(sub);
        if let Ok(rd) = std::fs::read_dir(&dir) {
            let mut items: Vec<_> = rd.flatten().collect();
            items.sort_by_key(|e| e.file_name());
            for e in items {
                let p = e.path();
                if !p.is_file() {
                    continue;
                }
                let name = e.file_name().to_string_lossy().into_owned();
                if name.ends_with("-wal") || name.ends_with("-shm") || name.ends_with("-journal") {
                    continue;
                }
                let rel = format!("{sub}/{name}");
                entries.push((rel, std::fs::read(&p)?));
            }
        }
    }
    let rep = neuralsgbd_storage::pack_archive(&entries, out_file)?;
    Ok(rep)
}

#[derive(Debug, Serialize)]
pub struct RestoreReport {
    pub source: String,
    pub dest: String,
    pub mode: String,
    pub files: usize,
    pub verified: HashMap<String, String>,
}

/// Extrai um container `.nsdb` para `dest` e valida integridade CRC32 de todos os WALs/segmentos.
pub fn unpack_db(archive_file: &Path, dest: &Path) -> Result<RestoreReport> {
    if dest.exists() && std::fs::read_dir(dest).map(|mut d| d.next().is_some()).unwrap_or(false) {
        anyhow::bail!("destino já existe e não está vazio: {}", dest.display());
    }
    let rep = neuralsgbd_storage::unpack_archive(archive_file, dest)?;
    let verified = verify_db(dest)?;
    Ok(RestoreReport {
        source: archive_file.display().to_string(),
        dest: dest.display().to_string(),
        mode: "nsdb-archive".into(),
        files: rep.files,
        verified,
    })
}

pub fn inspect_nsdb(archive_file: &Path) -> Result<neuralsgbd_storage::ArchiveReport> {
    Ok(neuralsgbd_storage::inspect_archive(archive_file)?)
}

#[allow(dead_code)]
pub fn parse_role(role: &str) -> Result<neuralsgbd_catalog::Role> {
    neuralsgbd_catalog::Role::parse(role)
        .with_context(|| format!("papel inválido: {role} (use read | ingest | admin)"))
}

#[derive(Debug, Serialize)]
pub struct IncrementalBackupReport {
    pub mode: String,
    pub dest: String,
    pub files_copied: usize,
    pub files_skipped: usize,
    pub bytes_copied: u64,
    pub verified: HashMap<String, String>,
}

/// Backup consistente incremental (ou completo se `dest` ainda não existir):
/// atualiza `catalog.sqlite` atomicamente via `VACUUM INTO` + rename, e copia
/// somente arquivos novos ou modificados em `wal/`, `segments/` e `indices/`.
pub fn backup_db_incremental(db: &Path, dest: &Path) -> Result<IncrementalBackupReport> {
    use std::io::Write;
    let is_incremental = dest.join("catalog.sqlite").exists();
    std::fs::create_dir_all(dest).context("criar diretório de backup")?;

    let catalog = Catalog::open(db).context("abrir catálogo origem")?;
    let tmp_cat = dest.join("catalog.sqlite.tmp");
    catalog.backup_to(&tmp_cat)?;
    std::fs::rename(&tmp_cat, dest.join("catalog.sqlite"))?;
    let _ = catalog.append_audit(
        "local",
        "admin",
        if is_incremental { "ops.backup_incremental" } else { "ops.backup_full" },
        &dest.display().to_string(),
        "ok",
        "{}",
    );
    drop(catalog);

    let mut files_copied = 1usize;
    let mut files_skipped = 0usize;
    let mut bytes_copied = std::fs::metadata(dest.join("catalog.sqlite"))
        .map(|m| m.len())
        .unwrap_or(0);

    for sub in ["wal", "segments", "indices"] {
        let src = db.join(sub);
        let dst = dest.join(sub);
        if !src.exists() {
            continue;
        }
        std::fs::create_dir_all(&dst)?;
        if let Ok(entries) = std::fs::read_dir(&src) {
            for e in entries.flatten() {
                let p = e.path();
                if !p.is_file() {
                    continue;
                }
                let name = e.file_name().to_string_lossy().into_owned();
                if name.ends_with("-wal") || name.ends_with("-shm") || name.ends_with("-journal") {
                    continue;
                }
                let target = dst.join(&name);
                let src_len = std::fs::metadata(&p).map(|m| m.len()).unwrap_or(0);
                let immutable = name.ends_with(".nsg") || name.ends_with(".nse") || name.ends_with(".nss");
                if is_incremental && immutable && target.exists() {
                    if std::fs::metadata(&target).map(|m| m.len()).unwrap_or(u64::MAX) == src_len {
                        files_skipped += 1;
                        continue;
                    }
                }
                let bytes = std::fs::read(&p)?;
                let mut f = std::fs::File::create(&target)?;
                f.write_all(&bytes)?;
                f.sync_all()?;
                files_copied += 1;
                bytes_copied += bytes.len() as u64;
            }
        }
    }
    let verified = verify_db(dest)?;
    Ok(IncrementalBackupReport {
        mode: if is_incremental { "incremental".into() } else { "full".into() },
        dest: dest.display().to_string(),
        files_copied,
        files_skipped,
        bytes_copied,
        verified,
    })
}

/// Restaura um banco a partir de um arquivo `.nsdb` OU de um diretório de backup.
pub fn restore_db(from: &Path, dest: &Path) -> Result<RestoreReport> {
    if from.is_file() {
        return unpack_db(from, dest);
    }
    if !from.is_dir() {
        anyhow::bail!("origem de restore não encontrada: {}", from.display());
    }
    let rep = backup_db_incremental(from, dest)?;
    Ok(RestoreReport {
        source: from.display().to_string(),
        dest: dest.display().to_string(),
        mode: "directory".into(),
        files: rep.files_copied,
        verified: rep.verified,
    })
}

#[derive(Debug, Serialize)]
pub struct RetentionReport {
    pub dry_run: bool,
    pub sessions_evaluated: usize,
    pub sessions_pruned: Vec<String>,
    pub files_removed: usize,
    pub bytes_reclaimed: u64,
}

/// Política de retenção: mantém as `keep_sessions` sessões mais recentes
/// (ou sessões dentro de `keep_days` dias quando informado). Remove arquivos
/// de segmento/WAL expirados preservando anotações/auditoria append-only.
pub fn apply_retention(
    db: &Path,
    keep_sessions: Option<usize>,
    keep_days: Option<u64>,
    dry_run: bool,
) -> Result<RetentionReport> {
    let catalog = Catalog::open(db)?;
    let mut sessions = catalog.list_sessions()?;
    let total = sessions.len();
    // Ordena da mais recente para a mais antiga por `started_at` (ISO-8601)
    sessions.sort_by(|a, b| b.started_at.cmp(&a.started_at));

    let cutoff_iso = keep_days.map(|days| {
        let secs = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs().saturating_sub(days * 86_400))
            .unwrap_or(0);
        unix_secs_to_iso(secs)
    });

    let mut to_prune = Vec::new();
    for (idx, s) in sessions.iter().enumerate() {
        let over_count = keep_sessions.map(|k| idx >= k).unwrap_or(false);
        let over_age = cutoff_iso
            .as_ref()
            .map(|c| !s.started_at.is_empty() && s.started_at.as_str() < c.as_str())
            .unwrap_or(false);
        if over_count || over_age {
            to_prune.push(s.session_id.clone());
        }
    }

    let mut files_removed = 0usize;
    let mut bytes_reclaimed = 0u64;
    for sid in &to_prune {
        let segs = catalog.list_segments(Some(sid))?;
        let evs = catalog.list_event_segments(Some(sid), None)?;
        let mut rels: Vec<String> = segs.into_iter().map(|s| s.path).collect();
        rels.extend(evs.into_iter().map(|e| e.path));
        for rel in &rels {
            let p = resolve_segment_path(db, rel);
            if let Ok(m) = std::fs::metadata(&p) {
                bytes_reclaimed += m.len();
                files_removed += 1;
                if !dry_run {
                    let _ = std::fs::remove_file(&p);
                }
            }
        }
        let wal = wal_dir(db).join(format!("{sid}.wal"));
        if let Ok(m) = std::fs::metadata(&wal) {
            bytes_reclaimed += m.len();
            files_removed += 1;
            if !dry_run {
                let _ = std::fs::remove_file(&wal);
            }
        }
        if !dry_run {
            let _ = catalog.prune_session_segments(sid)?;
        }
    }
    if !dry_run && !to_prune.is_empty() {
        let _ = catalog.append_audit(
            "local",
            "admin",
            "ops.retention",
            &format!("{} sessions", to_prune.len()),
            "ok",
            &serde_json::json!({
                "sessions_pruned": to_prune,
                "files_removed": files_removed,
                "bytes_reclaimed": bytes_reclaimed,
            })
            .to_string(),
        );
    }
    Ok(RetentionReport {
        dry_run,
        sessions_evaluated: total,
        sessions_pruned: to_prune,
        files_removed,
        bytes_reclaimed,
    })
}

fn unix_secs_to_iso(secs: u64) -> String {
    // Algoritmo de Howard Hinnant para civil-from-days (UTC, zero dependências).
    let z = (secs / 86_400) as i64 + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = if m <= 2 { y + 1 } else { y };
    let rem = secs % 86_400;
    let hh = rem / 3600;
    let mm = (rem % 3600) / 60;
    let ss = rem % 60;
    format!("{y:04}-{m:02}-{d:02} {hh:02}:{mm:02}:{ss:02}")
}

// ---------------- v0.6.0: Codecs, BIDS (EEG/iEEG), NWB 2.x, Zone Map de Sessão & EXPLAIN ANALYZE ----------------

/// Benchmark comparativo de codecs lossless (Delta+Zstd, DoD+Zstd, LPC2+Zstd, Delta+LZ4)
/// sobre um arquivo EDF real, uma sessão do banco ou um sinal neural sintético de 20s @ 250Hz.
pub fn bench_codecs_report(
    db: &Path,
    session_id: Option<&str>,
    edf_file: Option<&Path>,
) -> Result<Vec<neuralsgbd_storage::CodecBenchRow>> {
    let samples: Vec<i16> = if let Some(edf) = edf_file {
        let d = neuralsgbd_storage::read_edf(edf)?;
        d.data[..d.n_samples_per_channel].to_vec()
    } else if let Some(sid) = session_id {
        let loaded = load_session_signal(db, sid)?;
        loaded.data[..loaded.n_samples].to_vec()
    } else {
        synthetic_channel(20 * 250, 250.0, 0, 8000.0, 42)
    };
    Ok(neuralsgbd_storage::bench_codecs(&samples)?)
}

/// Exporta uma sessão para diretório BIDS v1.9 válido (EEG-BIDS ou iEEG-BIDS).
pub fn export_bids(
    db: &Path,
    session_id: &str,
    bids_dir: &Path,
    modality: &str,
) -> Result<neuralsgbd_storage::BidsExportReport> {
    let cat = Catalog::open(db)?;
    let sess = cat
        .list_sessions()?
        .into_iter()
        .find(|s| s.session_id == session_id)
        .with_context(|| format!("sessão não encontrada: {session_id}"))?;
    let loaded = load_session_signal(db, session_id)?;
    let segs = cat.list_segments(Some(session_id))?;
    let start_ts = segs.first().map(|s| s.start_device_ts_ns).unwrap_or(0);

    let mut events = Vec::new();
    for ann in cat.list_annotations(session_id)? {
        let onset_s = ((ann.device_ts_ns - start_ts) as f64 / 1e9).max(0.0);
        events.push((onset_s, 0.0, ann.kind, ann.payload_json));
    }
    for tr in cat.list_psychophysics_trials(Some(session_id))? {
        let onset_s = ((tr.device_ts_ns - start_ts) as f64 / 1e9).max(0.0);
        let dur_s = tr.reaction_time_ms.unwrap_or(0.0) / 1000.0;
        events.push((onset_s, dur_s, tr.task_type, tr.stimulus_json));
    }
    events.sort_by(|a, b| a.0.total_cmp(&b.0));

    let spec = neuralsgbd_storage::BidsExportSpec {
        subject_id: sess.subject_id,
        session_id: sess.session_id,
        task_name: if sess.protocol.is_empty() { "rest".into() } else { sess.protocol },
        modality: modality.to_string(),
        sample_rate_hz: loaded.sample_rate_hz,
        power_line_hz: 60.0,
        channel_names: loaded.channel_names,
        events,
        electrodes: Vec::new(),
    };
    Ok(neuralsgbd_storage::write_bids_session(bids_dir, &spec, &loaded.data)?)
}

#[derive(Debug, Serialize)]
pub struct BidsImportReport {
    pub bids_dir: String,
    pub runs_imported: usize,
    pub sessions: Vec<String>,
    pub total_events: usize,
}

/// Descobre e importa um dataset BIDS (EEG-BIDS / iEEG-BIDS): arquivos EDF/BDF + `*_events.tsv`.
pub fn import_bids(db: &Path, bids_dir: &Path, flush_seconds: usize) -> Result<BidsImportReport> {
    let runs = neuralsgbd_storage::discover_bids_runs(bids_dir)?;
    if runs.is_empty() {
        anyhow::bail!("nenhum arquivo .edf/.bdf encontrado em {}", bids_dir.display());
    }
    let mut sessions = Vec::new();
    let mut total_events = 0usize;
    for r in &runs {
        let proto = format!("BIDS_{}_{}", r.modality.to_uppercase(), r.task_name);
        import_edf(db, &r.data_file, &r.session_id, &r.subject_id, &proto, flush_seconds)?;
        if let Some(ev_path) = &r.events_tsv {
            let evs = neuralsgbd_storage::parse_bids_events_tsv(ev_path)?;
            for (onset, _dur, kind, val) in evs {
                let payload = if val.starts_with('{') {
                    val
                } else {
                    serde_json::json!({"value": val}).to_string()
                };
                let _ = add_annotation(db, &r.session_id, onset, &kind, &payload, None);
                total_events += 1;
            }
        }
        sessions.push(r.session_id.clone());
    }
    Ok(BidsImportReport {
        bids_dir: bids_dir.display().to_string(),
        runs_imported: runs.len(),
        sessions,
        total_events,
    })
}

#[derive(Debug, Serialize)]
pub struct NwbExportReport {
    pub session_id: String,
    pub path: String,
    pub nwb_version: String,
    pub n_channels: usize,
    pub n_samples: usize,
    pub n_trials: usize,
    pub n_annotations: usize,
    pub bytes_written: usize,
}

/// Exporta uma sessão completa em estrutura compatível com **NWB 2.7** (JSON estruturado
/// contendo `ElectricalSeries`, `subject`, `intervals/annotations`, `trials`, `units`,
/// `phosphene_map`, `electrode_health` e `device_telemetry`; convertível para `.nwb` HDF5
/// diretamente via `db.to_nwb()` no Python SDK).
pub fn export_nwb_json(db: &Path, session_id: &str, out_path: &Path) -> Result<NwbExportReport> {
    let cat = Catalog::open(db)?;
    let sess = cat
        .list_sessions()?
        .into_iter()
        .find(|s| s.session_id == session_id)
        .with_context(|| format!("sessão não encontrada: {session_id}"))?;
    let sig = read_signal(db, session_id, None, None, None)?;
    let anns = cat.list_annotations(session_id)?;
    let trials = cat.list_psychophysics_trials(Some(session_id))?;
    let units = cat.list_units(session_id)?;
    let phosphenes = cat.list_phosphene_map(Some(&sess.rig_id))?;
    let elec_health = cat.list_electrode_health(Some(&sess.rig_id))?;
    let telemetry = cat.list_telemetry(Some(session_id))?;
    let streams = cat.list_streams(Some(session_id))?;

    // Organiza `ElectricalSeries.data` como matriz `[n_samples][n_channels]` (convenção NWB)
    let nch = sig.channel_names.len();
    let ns = sig.n_samples;
    let mut matrix = Vec::with_capacity(ns);
    for i in 0..ns {
        let mut row = Vec::with_capacity(nch);
        for c in 0..nch {
            row.push(sig.data_uv[c * ns + i]);
        }
        matrix.push(row);
    }

    let nwb_doc = serde_json::json!({
        "nwb_version": "2.7.0",
        "identifier": format!("nsdb-{}", sess.session_id),
        "session_id": sess.session_id,
        "session_description": format!("Neural-SGBD session ({})", sess.protocol),
        "session_start_time": sess.started_at,
        "subject": {
            "subject_id": sess.subject_id,
        },
        "acquisition": {
            "ElectricalSeries": {
                "neurodata_type": "ElectricalSeries",
                "rate": sig.sample_rate_hz,
                "unit": "microvolts",
                "conversion": 1e-6,
                "channel_names": sig.channel_names,
                "n_samples": ns,
                "data": matrix,
            }
        },
        "intervals": {
            "annotations": anns,
            "trials": trials,
        },
        "units": units,
        "scratch": {
            "neuralink": {
                "rig_id": sess.rig_id,
                "phosphene_map": phosphenes,
                "electrode_health": elec_health,
                "device_telemetry": telemetry,
                "streams": streams,
            }
        }
    });

    if let Some(parent) = out_path.parent() {
        if !parent.as_os_str().is_empty() {
            std::fs::create_dir_all(parent)?;
        }
    }
    let bytes = serde_json::to_vec_pretty(&nwb_doc)?;
    std::fs::write(out_path, &bytes)?;
    Ok(NwbExportReport {
        session_id: session_id.to_string(),
        path: out_path.display().to_string(),
        nwb_version: "2.7.0".into(),
        n_channels: nch,
        n_samples: ns,
        n_trials: trials.len(),
        n_annotations: anns.len(),
        bytes_written: bytes.len(),
    })
}

#[derive(Debug, Serialize)]
pub struct SessionZoneMap {
    pub session_id: String,
    pub segments: usize,
    pub total_samples: usize,
    pub duration_s: f64,
    pub codecs: Vec<String>,
    pub bytes_raw: usize,
    pub bytes_compressed: usize,
    pub compression_ratio: f64,
    pub total_blocks: usize,
    pub flatline_blocks: usize,
    pub min_rms: f64,
    pub max_rms: f64,
    pub max_clipping_ratio: f64,
    pub bandpower_mean: [f64; 5],
}

/// Zone map agregado por sessão lido **exclusivamente dos cabeçalhos/footers `NIDX`**
/// (zero blocos descomprimidos).
pub fn session_zone_map(db: &Path, session_id: &str) -> Result<SessionZoneMap> {
    let cat = Catalog::open(db)?;
    let segs = cat.list_segments(Some(session_id))?;
    if segs.is_empty() {
        anyhow::bail!("nenhum segmento encontrado para a sessão '{session_id}'");
    }
    let mut total_samples = 0usize;
    let mut rate = 1.0f64;
    let mut bytes_raw = 0usize;
    let mut bytes_compressed = 0usize;
    let mut total_blocks = 0usize;
    let mut flatline_blocks = 0usize;
    let mut min_rms = f64::INFINITY;
    let mut max_rms = 0.0f64;
    let mut max_clip = 0.0f64;
    let mut bp_sum = [0.0f64; 5];
    let mut codecs_set = std::collections::BTreeSet::new();

    for seg in &segs {
        let r = SegmentReader::open(resolve_segment_path(db, &seg.path))?;
        rate = r.header.sample_rate_hz.max(1.0);
        if r.header.shard_index == 0 {
            total_samples += r.header.n_samples_per_channel;
        }
        bytes_raw += seg.bytes_raw as usize;
        bytes_compressed += seg.bytes_compressed as usize;
        codecs_set.insert(r.header.codec.clone());
        for b in &r.blocks {
            total_blocks += 1;
            if b.stats.flatline { flatline_blocks += 1; }
            if b.stats.rms < min_rms { min_rms = b.stats.rms; }
            if b.stats.rms > max_rms { max_rms = b.stats.rms; }
            if b.stats.clipping_ratio > max_clip { max_clip = b.stats.clipping_ratio; }
            for k in 0..5 {
                bp_sum[k] += b.stats.bandpower[k];
            }
        }
    }
    let mut bp_mean = [0.0f64; 5];
    if total_blocks > 0 {
        for k in 0..5 {
            bp_mean[k] = bp_sum[k] / total_blocks as f64;
        }
    }
    Ok(SessionZoneMap {
        session_id: session_id.to_string(),
        segments: segs.len(),
        total_samples,
        duration_s: total_samples as f64 / rate,
        codecs: codecs_set.into_iter().collect(),
        bytes_raw,
        bytes_compressed,
        compression_ratio: bytes_raw as f64 / bytes_compressed.max(1) as f64,
        total_blocks,
        flatline_blocks,
        min_rms: if min_rms.is_finite() { min_rms } else { 0.0 },
        max_rms,
        max_clipping_ratio: max_clip,
        bandpower_mean: bp_mean,
    })
}

#[derive(Debug, Serialize)]
pub struct ExplainAnalyzeReport {
    pub session_id: String,
    pub segments_scanned: usize,
    pub blocks_read: usize,
    pub blocks_pruned: usize,
    pub prune_ratio: f64,
    pub bytes_compressed_read: usize,
    pub bytes_compressed_saved: usize,
    pub codecs: Vec<String>,
    pub windows_produced: usize,
    pub wall_time_ms: f64,
    pub plan_text: String,
}

/// `EXPLAIN ANALYZE` detalhado para `SIGNAL_WINDOWS`: mede tempo real, blocos
/// lidos vs podados por zone map, bytes economizados e codecs usados.
pub fn explain_analyze_windows(
    db: &Path,
    session_id: &str,
    opts: &QueryWindowsOpts,
) -> Result<ExplainAnalyzeReport> {
    let cat = Catalog::open(db)?;
    let segs = cat.list_segments(Some(session_id))?;
    let mut codecs_set = std::collections::BTreeSet::new();
    let mut comp_read = 0usize;
    let mut comp_saved = 0usize;
    for seg in &segs {
        let r = SegmentReader::open(resolve_segment_path(db, &seg.path))?;
        codecs_set.insert(r.header.codec.clone());
        let full_fast = !opts.car
            && opts.channels.is_none()
            && opts.start_s.is_none()
            && opts.end_s.is_none()
            && ((r.header.n_samples_per_channel as f64 / r.header.sample_rate_hz) - opts.duration_s).abs() < 1e-6;
        for b in &r.blocks {
            let keep = !b.stats.flatline && b.stats.clipping_ratio <= opts.max_clipping;
            if full_fast || !keep {
                comp_saved += b.comp_len;
            } else {
                comp_read += b.comp_len;
            }
        }
    }

    let t0 = std::time::Instant::now();
    let qw = query_windows_with_opts(db, session_id, opts)?;
    let wall_ms = t0.elapsed().as_secs_f64() * 1000.0;

    let total_blk = qw.explain.blocks_read + qw.explain.blocks_pruned;
    let prune_ratio = if total_blk == 0 {
        0.0
    } else {
        qw.explain.blocks_pruned as f64 / total_blk as f64
    };
    let codecs: Vec<String> = codecs_set.into_iter().collect();
    let plan_text = format!(
        "EXPLAIN ANALYZE SIGNAL_WINDOWS(session='{session_id}', duration={}s, step={}s, max_clipping={}, car={})\n\
         ├─ SegmentScan (NIDX footer): {} segmento(s) · codecs=[{}]\n\
         ├─ ZoneMapFilter: {} bloco(s) lido(s), {} podado(s) ({:.1}% pruning)\n\
         ├─ IO Bytes (compressed): {} B lidos · {} B economizados\n\
         └─ WindowDSP (realfft SIMD): {} janela(s) em {:.2} ms",
        opts.duration_s,
        opts.step_s,
        opts.max_clipping,
        opts.car,
        qw.explain.segments,
        codecs.join(","),
        qw.explain.blocks_read,
        qw.explain.blocks_pruned,
        prune_ratio * 100.0,
        comp_read,
        comp_saved,
        qw.windows.len(),
        wall_ms
    );

    Ok(ExplainAnalyzeReport {
        session_id: session_id.to_string(),
        segments_scanned: qw.explain.segments,
        blocks_read: qw.explain.blocks_read,
        blocks_pruned: qw.explain.blocks_pruned,
        prune_ratio,
        bytes_compressed_read: comp_read,
        bytes_compressed_saved: comp_saved,
        codecs,
        windows_produced: qw.windows.len(),
        wall_time_ms: wall_ms,
        plan_text,
    })
}

// ---------------- v1.0.0: Backup de Tabelas em Parquet e Apache Iceberg v2 ----------------

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum LakehouseFormat {
    Parquet,
    Iceberg,
}

impl LakehouseFormat {
    pub fn parse(s: &str) -> Result<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "parquet" | "pq" => Ok(LakehouseFormat::Parquet),
            "iceberg" | "iceberg-v2" => Ok(LakehouseFormat::Iceberg),
            other => anyhow::bail!("formato lakehouse inválido '{other}' (use parquet | iceberg)"),
        }
    }
    pub fn as_str(self) -> &'static str {
        match self {
            LakehouseFormat::Parquet => "parquet",
            LakehouseFormat::Iceberg => "iceberg",
        }
    }
}

#[derive(Debug, Serialize)]
pub struct LakehouseBackupReport {
    pub format: String,
    pub dest: String,
    pub tables_exported: usize,
    pub total_rows: usize,
    pub total_bytes: u64,
    pub tables: Vec<neuralsgbd_storage::LakehouseTableReport>,
}

fn catalog_table_to_lakehouse(
    name: &str,
    cols: &[(String, String)],
    rows: &[Vec<neuralsgbd_catalog::CatalogCell>],
) -> neuralsgbd_storage::TableData {
    use neuralsgbd_catalog::CatalogCell;
    use neuralsgbd_storage::TableColumn;
    let mut columns = Vec::with_capacity(cols.len());
    for (ci, (cname, ctype)) in cols.iter().enumerate() {
        let up = ctype.to_ascii_uppercase();
        if up.contains("INT") {
            let values = rows
                .iter()
                .map(|r| match &r[ci] {
                    CatalogCell::Int(v) => Some(*v),
                    CatalogCell::Float(v) => Some(*v as i64),
                    CatalogCell::Text(s) => s.parse().ok(),
                    CatalogCell::Null => None,
                })
                .collect();
            columns.push(TableColumn::Int64 { name: cname.clone(), values });
        } else if up.contains("REAL") || up.contains("FLOA") || up.contains("DOUB") {
            let values = rows
                .iter()
                .map(|r| match &r[ci] {
                    CatalogCell::Float(v) => Some(*v),
                    CatalogCell::Int(v) => Some(*v as f64),
                    CatalogCell::Text(s) => s.parse().ok(),
                    CatalogCell::Null => None,
                })
                .collect();
            columns.push(TableColumn::Float64 { name: cname.clone(), values });
        } else {
            let values = rows
                .iter()
                .map(|r| match &r[ci] {
                    CatalogCell::Text(s) => Some(s.clone()),
                    CatalogCell::Int(v) => Some(v.to_string()),
                    CatalogCell::Float(v) => Some(v.to_string()),
                    CatalogCell::Null => None,
                })
                .collect();
            columns.push(TableColumn::Utf8 { name: cname.clone(), values });
        }
    }
    neuralsgbd_storage::TableData {
        name: name.to_string(),
        columns,
    }
}

fn build_signal_windows_table(db: &Path) -> Result<neuralsgbd_storage::TableData> {
    use neuralsgbd_storage::TableColumn;
    let cat = Catalog::open(db)?;
    let sessions = cat.list_sessions()?;
    let mut session_id = Vec::new();
    let mut subject_id = Vec::new();
    let mut segment_seq = Vec::new();
    let mut window_index = Vec::new();
    let mut start_device_ts_ns = Vec::new();
    let mut channels_used = Vec::new();
    let mut mean_rms = Vec::new();
    let mut max_clipping_ratio = Vec::new();
    let mut bp_delta = Vec::new();
    let mut bp_theta = Vec::new();
    let mut bp_alpha = Vec::new();
    let mut bp_beta = Vec::new();
    let mut bp_gamma = Vec::new();

    for s in &sessions {
        if let Ok(qw) = query_windows(db, &s.session_id, 1.0, 1.0, 1.0) {
            for w in qw.windows {
                session_id.push(Some(s.session_id.clone()));
                subject_id.push(Some(s.subject_id.clone()));
                segment_seq.push(Some(w.segment_seq as i64));
                window_index.push(Some(w.window_index as i64));
                start_device_ts_ns.push(Some(w.start_device_ts_ns));
                channels_used.push(Some(w.channels_used as i64));
                mean_rms.push(Some(w.mean_rms));
                max_clipping_ratio.push(Some(w.max_clipping_ratio));
                bp_delta.push(Some(w.bandpower_mean[0]));
                bp_theta.push(Some(w.bandpower_mean[1]));
                bp_alpha.push(Some(w.bandpower_mean[2]));
                bp_beta.push(Some(w.bandpower_mean[3]));
                bp_gamma.push(Some(w.bandpower_mean[4]));
            }
        }
    }

    Ok(neuralsgbd_storage::TableData {
        name: "signal_windows".into(),
        columns: vec![
            TableColumn::Utf8 { name: "session_id".into(), values: session_id },
            TableColumn::Utf8 { name: "subject_id".into(), values: subject_id },
            TableColumn::Int64 { name: "segment_seq".into(), values: segment_seq },
            TableColumn::Int64 { name: "window_index".into(), values: window_index },
            TableColumn::Int64 { name: "start_device_ts_ns".into(), values: start_device_ts_ns },
            TableColumn::Int64 { name: "channels_used".into(), values: channels_used },
            TableColumn::Float64 { name: "mean_rms".into(), values: mean_rms },
            TableColumn::Float64 { name: "max_clipping_ratio".into(), values: max_clipping_ratio },
            TableColumn::Float64 { name: "bandpower_delta".into(), values: bp_delta },
            TableColumn::Float64 { name: "bandpower_theta".into(), values: bp_theta },
            TableColumn::Float64 { name: "bandpower_alpha".into(), values: bp_alpha },
            TableColumn::Float64 { name: "bandpower_beta".into(), values: bp_beta },
            TableColumn::Float64 { name: "bandpower_gamma".into(), values: bp_gamma },
        ],
    })
}

/// Exporta/faz backup das tabelas do catálogo (e opcionalmente `signal_windows`)
/// em **Apache Parquet (ZSTD)** ou **Apache Iceberg v2** (warehouse com snapshots
/// incrementais `v1 → v2 → ...`, manifestos Avro OCF e `version-hint.text`).
pub fn backup_tables(
    db: &Path,
    dest: &Path,
    format: LakehouseFormat,
    tables_filter: Option<&[String]>,
    include_windows: bool,
) -> Result<LakehouseBackupReport> {
    std::fs::create_dir_all(dest).context("criar diretório de backup lakehouse")?;
    let cat = Catalog::open(db)?;
    let selected: Vec<&str> = match tables_filter {
        Some(list) if !list.is_empty() => neuralsgbd_catalog::EXPORTABLE_TABLES
            .iter()
            .copied()
            .filter(|t| list.iter().any(|x| x.eq_ignore_ascii_case(t)))
            .collect(),
        _ => neuralsgbd_catalog::EXPORTABLE_TABLES.to_vec(),
    };

    let mut reports = Vec::new();
    let mut total_rows = 0usize;
    let mut total_bytes = 0u64;

    let mut export_one = |td: &neuralsgbd_storage::TableData| -> Result<()> {
        let rep = match format {
            LakehouseFormat::Parquet => {
                let pq_path = dest.join(format!("{}.parquet", td.name));
                let bytes = neuralsgbd_storage::write_parquet_table(td, &pq_path)?;
                neuralsgbd_storage::LakehouseTableReport {
                    table: td.name.clone(),
                    rows: td.row_count(),
                    data_file: pq_path.display().to_string(),
                    bytes,
                    metadata_file: None,
                    snapshot_id: None,
                    iceberg_version: None,
                }
            }
            LakehouseFormat::Iceberg => neuralsgbd_storage::write_iceberg_table(td, dest)?,
        };
        total_rows += rep.rows;
        total_bytes += rep.bytes;
        reports.push(rep);
        Ok(())
    };

    for tname in selected {
        let (cols, rows) = cat.dump_table(tname)?;
        let td = catalog_table_to_lakehouse(tname, &cols, &rows);
        export_one(&td)?;
    }

    if include_windows {
        let win_td = build_signal_windows_table(db)?;
        export_one(&win_td)?;
    }

    let summary = LakehouseBackupReport {
        format: format.as_str().into(),
        dest: dest.display().to_string(),
        tables_exported: reports.len(),
        total_rows,
        total_bytes,
        tables: reports,
    };
    let _ = std::fs::write(
        dest.join("nsdb_lakehouse_manifest.json"),
        serde_json::to_string_pretty(&summary)?,
    );
    let _ = cat.append_audit(
        "local",
        "admin",
        if format == LakehouseFormat::Iceberg { "ops.backup_iceberg" } else { "ops.backup_parquet" },
        &dest.display().to_string(),
        "ok",
        &serde_json::json!({"tables": summary.tables_exported, "rows": summary.total_rows, "bytes": summary.total_bytes}).to_string(),
    );
    Ok(summary)
}
