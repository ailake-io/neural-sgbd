//! Camada de serviço compartilhada por CLI e UI web.
//! Toda regra (ingestão sintética, janelas com pruning, visualização de sinal)
//! mora aqui uma única vez.

use anyhow::{Context, Result};
use neuralsgbd_catalog::{Catalog, SegmentRow, SessionRow};
use neuralsgbd_core::{default_channel_names, ChannelStats, ClockSync, Frame, SignalChunk};
use neuralsgbd_dsp::{channel_stats, signal_window_starts, synthetic_channel};
use neuralsgbd_storage::{read_wal, recover_wal, write_segment, RingBuffer, SegmentReader};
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
    for (i, name) in names.iter().enumerate() {
        let ang = 2.0 * std::f64::consts::PI * i as f64 / opts.channels.max(1) as f64;
        catalog.add_electrode(&rig_id, name, 0.09 * ang.cos(), 0.09 * ang.sin(), 0.05, "synthetic-ref")?;
    }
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
            let info = write_segment(seg_dir(db).join(&file_name), seg_seq, &chunk, clock)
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
    for name in &edf.channel_names {
        catalog.add_electrode(&rig_id, name, 0.0, 0.0, 0.0, "edf-original")?;
    }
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
    // TALs → anotações append-only (device_ts relativo ao início da sessão)
    let mut ann = 0usize;
    for (onset_s, label) in &edf.annotations {
        let ts = (onset_s * 1e9) as i64;
        catalog.add_annotation(&neuralsgbd_catalog::Annotation {
            annotation_id: format!("edf-{session_id}-{ann}"),
            session_id: session_id.to_string(),
            device_ts_ns: ts,
            ingest_ts_ns: clock.device_to_ingest(ts),
            kind: "edf_tal".into(),
            payload_json: serde_json::json!({"label": label, "source": file.file_name().unwrap_or_default().to_string_lossy()}).to_string(),
            version: 0,
            supersedes_id: None,
        })?;
        ann += 1;
    }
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
    for name in &names {
        catalog.add_electrode(&rig_id, name, 0.0, 0.0, 0.0, "device-original")?;
    }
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
    let ring = RingBuffer::new(4096);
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
    for name in &header.channel_names {
        catalog.add_electrode(&rig_id, name, 0.0, 0.0, 0.0, "replica")?;
    }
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
        &format!("seg-{session_id}-{}", header.seq), session_id,
        &format!("segments/{file_name}"), header.seq,
        header.start_device_ts_ns, header.end_device_ts_ns,
        header.n_channels, header.n_samples_per_channel,
        bytes_raw, bytes_comp, &serde_json::to_string(header)?,
    )?;
    Ok(())
}

/// Mescla resultados de janelas de vários nós (fan-out), deduplicando por
/// (segmento, instante). O fetching HTTP fica no chamador (web/CLI) para o
/// serviço embutido não depender de rede.
pub fn merge_cluster_windows(local: QueryWindowsResult, peer_results: &[QueryWindowsResult]) -> QueryWindowsResult {
    let mut seen_files: std::collections::HashSet<String> = local.windows.iter().map(|w| w.segment_file.clone()).collect();
    let mut seen_windows: std::collections::HashSet<(String, i64)> = local.windows.iter()
        .map(|w| (w.segment_file.clone(), w.start_device_ts_ns)).collect();
    let mut explain = local.explain.clone();
    let mut windows = local.windows;
    for peer in peer_results {
        let mut contributed = false;
        for w in &peer.windows {
            let key = (w.segment_file.clone(), w.start_device_ts_ns);
            if seen_windows.insert(key) {
                seen_files.insert(w.segment_file.clone());
                windows.push(w.clone());
                contributed = true;
            }
        }
        if contributed {
            explain.blocks_total += peer.explain.blocks_total;
            explain.blocks_read += peer.explain.blocks_read;
            explain.blocks_pruned += peer.explain.blocks_pruned;
        }
    }
    windows.sort_by_key(|w| w.start_device_ts_ns);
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
    for name in &names {
        catalog.add_electrode(&rig_id, name, 0.0, 0.0, 0.0, "zarr")?;
    }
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
    let mut names: Option<Vec<String>> = None;
    let mut data: Vec<i16> = Vec::new();
    let mut ingest_ts: Vec<i64> = Vec::new();
    let mut rate = 0.0f64;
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
        if data.is_empty() {
            data = chunk.data;
        } else {
            // anexa canal a canal (channel-major de segmentos consecutivos)
            let prev_ns = ingest_ts.len() - ns;
            let mut merged = vec![0i16; data.len() + chunk.data.len()];
            for c in 0..nch {
                merged[c * (prev_ns + ns)..c * (prev_ns + ns) + prev_ns]
                    .copy_from_slice(&data[c * prev_ns..(c + 1) * prev_ns]);
                merged[c * (prev_ns + ns) + prev_ns..(c + 1) * (prev_ns + ns)]
                    .copy_from_slice(&chunk.channel(c));
            }
            data = merged;
        }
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

/// Últimos `frames` do WAL de uma sessão (acesso closed-loop aos quadros
/// recentes, antes/depois do flush em segmentos). Leitura tolerante a cauda
/// parcial de crash (usa só registros com CRC válido).
pub fn tail_frames(db: &Path, session_id: &str, frames: usize) -> Result<Vec<TailFrame>> {
    let wal_path = wal_dir(db).join(format!("{session_id}.wal"));
    let scan = neuralsgbd_storage::read_wal(&wal_path)
        .with_context(|| format!("ler WAL {}", wal_path.display()))?;
    let skip = scan.frames.len().saturating_sub(frames.max(1));
    Ok(scan.frames.iter().skip(skip).map(|f| {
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
    }).collect())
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

pub fn query_windows(
    db: &Path,
    session_id: &str,
    duration_s: f64,
    step_s: f64,
    max_clipping: f64,
) -> Result<QueryWindowsResult> {
    let catalog = Catalog::open(db).context("abrir catálogo")?;
    let segments = catalog.list_segments(Some(session_id))?;
    let mut explain = ExplainInfo { segments: segments.len(), blocks_total: 0, blocks_read: 0, blocks_pruned: 0 };
    let mut windows = Vec::new();
    for seg in &segments {
        let path = resolve_segment_path(db, &seg.path);
        let reader = SegmentReader::open(&path).with_context(|| format!("abrir {}", path.display()))?;
        explain.blocks_total += reader.blocks.len();
        let rate = reader.header.sample_rate_hz;
        let (chunk, read, pruned) =
            reader.read_chunk_where(|s| s.clipping_ratio <= max_clipping && !s.flatline)?;
        explain.blocks_read += read;
        explain.blocks_pruned += pruned;
        if chunk.n_channels() == 0 { continue; }
        let dur = (duration_s * rate) as usize;
        let step = (step_s * rate).max(1.0) as usize;
        for (wi, start) in signal_window_starts(chunk.n_samples_per_channel(), dur, step).iter().enumerate() {
            let mut rms_sum = 0.0;
            let mut bp_sum = [0.0; 5];
            let mut max_clip = 0.0f64;
            let mut any_flat = false;
            for c in 0..chunk.n_channels() {
                let st = channel_stats(&chunk.channel(c)[*start..start + dur], rate);
                rms_sum += st.rms;
                max_clip = max_clip.max(st.clipping_ratio);
                any_flat |= st.flatline;
                for b in 0..5 { bp_sum[b] += st.bandpower[b]; }
            }
            let nch = chunk.n_channels() as f64;
            windows.push(WindowSummary {
                segment_file: seg.file_name.clone(),
                segment_seq: seg.seq as u64,
                window_index: wi,
                start_sample: *start,
                start_device_ts_ns: chunk.start_device_ts_ns + (*start as f64 * 1e9 / rate) as i64,
                channels_used: chunk.n_channels(),
                channel_names_used: chunk.channel_names.clone(),
                mean_rms: rms_sum / nch,
                max_clipping_ratio: max_clip,
                bandpower_mean: bp_sum.map(|v| v / nch),
                any_flatline: any_flat,
            });
        }
    }
    Ok(QueryWindowsResult {
        session_id: session_id.to_string(),
        duration_s,
        step_s,
        max_clipping,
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
