//! Neural-SGBD embutido, tipo DuckDB (ADR-0009): abra o banco no seu processo,
//! sem servidor. A CLI (`nsdb`) e a UI web são clientes finos desta mesma API.
//!
//! ```rust,no_run
//! use neuralsgbd::Database;
//! let db = Database::open("meu-banco.nsdb")?; // diretório = um banco
//! let report = db.ingest_synthetic_default(64, 1000, 10)?;
//! let windows = db.query_windows("sess-demo-001", 1.0, 1.0, 0.01)?;
//! # anyhow::Result::<()>::Ok(())
//! ```

pub mod cluster;
pub mod service;

use anyhow::Result;
use neuralsgbd_storage::SegmentReader;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

const MAX_CACHED_READERS: usize = 64;

/// Handle de banco embutido (equivalente a uma conexão DuckDB aberta), com
/// cache limitado de `SegmentReader` (zone maps/FDs) para leituras repetidas.
#[derive(Clone)]
pub struct Database {
    path: PathBuf,
    readers: Arc<Mutex<HashMap<PathBuf, Arc<SegmentReader>>>>,
}

impl std::fmt::Debug for Database {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Database").field("path", &self.path).finish()
    }
}

impl Database {
    /// Abre (criando se necessário) o banco em `path` — diretório único
    /// contendo `catalog.sqlite`, `wal/` e `segments/`.
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref().to_path_buf();
        let _ = neuralsgbd_catalog::Catalog::open(&path)?;
        std::fs::create_dir_all(service::wal_dir(&path))?;
        std::fs::create_dir_all(service::seg_dir(&path))?;
        Ok(Self {
            path,
            readers: Arc::new(Mutex::new(HashMap::new())),
        })
    }

    /// Abre (ou reutiliza do cache) um `SegmentReader` imutável.
    pub fn open_segment_cached(&self, seg_path: impl AsRef<Path>) -> Result<Arc<SegmentReader>> {
        let p = seg_path.as_ref().to_path_buf();
        if let Ok(guard) = self.readers.lock() {
            if let Some(r) = guard.get(&p) {
                return Ok(r.clone());
            }
        }
        let r = Arc::new(SegmentReader::open(&p)?);
        if let Ok(mut guard) = self.readers.lock() {
            if guard.len() >= MAX_CACHED_READERS {
                guard.clear();
            }
            guard.insert(p, r.clone());
        }
        Ok(r)
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Abre um escritor de sessão streaming com flush assíncrono em background
    /// e `RingBuffer` acessível para closed-loop no mesmo processo.
    pub fn open_session(
        &self,
        session_id: &str,
        subject_id: &str,
        protocol: &str,
        channel_names: &[String],
        sample_rate_hz: f64,
    ) -> Result<service::SessionWriter> {
        service::SessionWriter::open(
            &self.path,
            session_id,
            subject_id,
            protocol,
            channel_names,
            sample_rate_hz,
            4,
            16,
        )
    }

    /// Ingere matriz 2D `f32` (`n_channels × n_samples`, channel-major) com
    /// escala física automática (`scale_uv`/`offset_uv`) por canal.
    #[allow(clippy::too_many_arguments)]
    pub fn ingest_array_f32(
        &self,
        session_id: &str,
        subject_id: &str,
        protocol: &str,
        channel_names: &[String],
        sample_rate_hz: f64,
        data_f32: &[f32],
        flush_seconds: usize,
    ) -> Result<service::IngestReport> {
        service::ingest_array_f32(
            &self.path,
            session_id,
            subject_id,
            protocol,
            channel_names,
            sample_rate_hz,
            data_f32,
            flush_seconds,
        )
    }

    /// Lê sinal físico em µV (`f32`) com filtro opcional de canais e tempo.
    pub fn read_signal(
        &self,
        session_id: &str,
        channels: Option<&[String]>,
        start_s: Option<f64>,
        end_s: Option<f64>,
    ) -> Result<service::ReadSignalResult> {
        service::read_signal(&self.path, session_id, channels, start_s, end_s)
    }

    /// Importa automaticamente `.edf`, `.bdf`, `.csv` ou diretório Zarr v2.
    pub fn import_auto(
        &self,
        source: impl AsRef<Path>,
        session_id: &str,
        subject_id: &str,
        protocol: &str,
        rate_hint: Option<f64>,
        flush_seconds: usize,
    ) -> Result<serde_json::Value> {
        service::import_auto(&self.path, source.as_ref(), session_id, subject_id, protocol, rate_hint, flush_seconds)
    }

    /// Exporta sinal da sessão para `.csv` ou `.npy` (NumPy 2D float32).
    pub fn export_signal(
        &self,
        session_id: &str,
        dest: impl AsRef<Path>,
        channels: Option<&[String]>,
        start_s: Option<f64>,
        end_s: Option<f64>,
    ) -> Result<service::ExportReport> {
        service::export_signal(&self.path, session_id, dest.as_ref(), channels, start_s, end_s)
    }

    /// Remove WALs já garantidos em segmentos verificados, recuperando espaço.
    pub fn compact(&self) -> Result<service::CompactReport> {
        service::compact_wals(&self.path)
    }

    pub fn backup(&self, dest: impl AsRef<Path>) -> Result<std::collections::HashMap<String, String>> {
        service::backup_db(&self.path, dest.as_ref())
    }

    pub fn backup_incremental(&self, dest: impl AsRef<Path>) -> Result<service::IncrementalBackupReport> {
        service::backup_db_incremental(&self.path, dest.as_ref())
    }

    pub fn backup_tables(
        &self,
        dest: impl AsRef<Path>,
        format: service::LakehouseFormat,
        tables: Option<&[String]>,
        include_windows: bool,
    ) -> Result<service::LakehouseBackupReport> {
        service::backup_tables(&self.path, dest.as_ref(), format, tables, include_windows)
    }

    pub fn pack(&self, out_file: impl AsRef<Path>) -> Result<neuralsgbd_storage::ArchiveReport> {
        service::pack_db(&self.path, out_file.as_ref())
    }

    pub fn unpack(archive_file: impl AsRef<Path>, dest: impl AsRef<Path>) -> Result<service::RestoreReport> {
        service::unpack_db(archive_file.as_ref(), dest.as_ref())
    }

    pub fn apply_retention(
        &self,
        keep_sessions: Option<usize>,
        keep_days: Option<u64>,
        dry_run: bool,
    ) -> Result<service::RetentionReport> {
        service::apply_retention(&self.path, keep_sessions, keep_days, dry_run)
    }

    pub fn create_api_key(&self, name: &str, role: neuralsgbd_catalog::Role) -> Result<(neuralsgbd_catalog::ApiKeyRow, String)> {
        let cat = neuralsgbd_catalog::Catalog::open(&self.path)?;
        Ok(cat.create_api_key(name, role)?)
    }

    pub fn audit_log(&self, limit: usize, action: Option<&str>) -> Result<Vec<neuralsgbd_catalog::AuditRow>> {
        let cat = neuralsgbd_catalog::Catalog::open(&self.path)?;
        Ok(cat.list_audit(limit, action)?)
    }

    // ---------- v0.6.0: Codecs, BIDS, NWB 2.x, Zone Map de Sessão & EXPLAIN ANALYZE ----------

    pub fn bench_codecs(
        &self,
        session_id: Option<&str>,
        edf_file: Option<&Path>,
    ) -> Result<Vec<neuralsgbd_storage::CodecBenchRow>> {
        service::bench_codecs_report(&self.path, session_id, edf_file)
    }

    pub fn export_bids(
        &self,
        session_id: &str,
        bids_dir: impl AsRef<Path>,
        modality: &str,
    ) -> Result<neuralsgbd_storage::BidsExportReport> {
        service::export_bids(&self.path, session_id, bids_dir.as_ref(), modality)
    }

    pub fn import_bids(&self, bids_dir: impl AsRef<Path>, flush_seconds: usize) -> Result<service::BidsImportReport> {
        service::import_bids(&self.path, bids_dir.as_ref(), flush_seconds)
    }

    pub fn export_nwb_json(&self, session_id: &str, out_path: impl AsRef<Path>) -> Result<service::NwbExportReport> {
        service::export_nwb_json(&self.path, session_id, out_path.as_ref())
    }

    pub fn session_zone_map(&self, session_id: &str) -> Result<service::SessionZoneMap> {
        service::session_zone_map(&self.path, session_id)
    }

    pub fn explain_analyze(
        &self,
        session_id: &str,
        opts: &service::QueryWindowsOpts,
    ) -> Result<service::ExplainAnalyzeReport> {
        service::explain_analyze_windows(&self.path, session_id, opts)
    }

    pub fn ingest_synthetic(&self, opts: &service::IngestOpts) -> Result<service::IngestReport> {
        service::ingest_synthetic(&self.path, opts)
    }

    /// Atalho com os padrões do demo (sess-demo-001/S01).
    pub fn ingest_synthetic_default(
        &self,
        channels: usize,
        sample_rate_hz: usize,
        seconds: usize,
    ) -> Result<service::IngestReport> {
        let mut opts = service::IngestOpts::default();
        opts.channels = channels;
        opts.sample_rate_hz = sample_rate_hz;
        opts.seconds = seconds;
        self.ingest_synthetic(&opts)
    }

    pub fn query_windows(
        &self,
        session_id: &str,
        duration_s: f64,
        step_s: f64,
        max_clipping: f64,
    ) -> Result<service::QueryWindowsResult> {
        service::query_windows(&self.path, session_id, duration_s, step_s, max_clipping)
    }

    pub fn query_windows_with_opts(
        &self,
        session_id: &str,
        opts: &service::QueryWindowsOpts,
    ) -> Result<service::QueryWindowsResult> {
        service::query_windows_with_opts(&self.path, session_id, opts)
    }

    pub fn annotate(
        &self,
        session_id: &str,
        offset_s: f64,
        kind: &str,
        payload_json: &str,
        supersedes: Option<&str>,
    ) -> Result<i64> {
        service::add_annotation(&self.path, session_id, offset_s, kind, payload_json, supersedes)
    }

    pub fn annotations(&self, session_id: &str, as_of: Option<&str>) -> Result<Vec<neuralsgbd_catalog::Annotation>> {
        let cat = neuralsgbd_catalog::Catalog::open(&self.path)?;
        Ok(match as_of {
            Some(ts) => cat.list_annotations_as_of(session_id, ts)?,
            None => cat.list_annotations(session_id)?,
        })
    }

    pub fn sessions(&self) -> Result<Vec<neuralsgbd_catalog::SessionRow>> {
        Ok(neuralsgbd_catalog::Catalog::open(&self.path)?.list_sessions()?)
    }

    pub fn subjects(&self) -> Result<Vec<neuralsgbd_catalog::Subject>> {
        Ok(neuralsgbd_catalog::Catalog::open(&self.path)?.list_subjects()?)
    }

    pub fn assessments(&self, subject_id: Option<&str>) -> Result<Vec<neuralsgbd_catalog::Assessment>> {
        Ok(neuralsgbd_catalog::Catalog::open(&self.path)?.list_assessments(subject_id)?)
    }

    pub fn similar_windows(
        &self,
        session_id: &str,
        segment_seq: u64,
        window_index: usize,
        k: usize,
    ) -> Result<Vec<service::SimilarWindow>> {
        service::similar_windows(&self.path, session_id, segment_seq, window_index, k)
    }

    pub fn tail_frames(&self, session_id: &str, frames: usize) -> Result<Vec<service::TailFrame>> {
        service::tail_frames(&self.path, session_id, frames)
    }

    pub fn segments(&self, session_id: Option<&str>) -> Result<Vec<service::SegmentDetail>> {
        service::segments_with_quality(&self.path, session_id)
    }

    pub fn verify(&self) -> Result<std::collections::HashMap<String, String>> {
        service::verify_db(&self.path)
    }

    pub fn status(&self) -> Result<service::StatusInfo> {
        service::status(&self.path)
    }

    pub fn align_sessions(
        &self,
        primary: &str,
        secondary: &str,
        target_rate: Option<f64>,
    ) -> Result<service::AlignReport> {
        service::align_sessions(&self.path, primary, secondary, target_rate)
    }

    pub fn split_by_subject(&self, ratio_train: f64, seed: u64) -> Result<service::SplitResult> {
        service::split_by_subject(&self.path, ratio_train, seed)
    }

    pub fn register_unit(&self, session: &str, channel: &str, area: &str, quality: Option<f64>) -> Result<neuralsgbd_catalog::UnitRow> {
        service::register_unit(&self.path, session, channel, area, quality)
    }

    pub fn add_spikes_seconds(&self, unit_id: &str, offsets_s: &[f64]) -> Result<usize> {
        service::add_spikes_seconds(&self.path, unit_id, offsets_s)
    }

    pub fn add_stimulation_pulse(&self, session: &str, offset_s: f64, channel: &str, amplitude_ua: Option<f64>, freq_hz: Option<f64>, width_ms: Option<f64>) -> Result<neuralsgbd_catalog::PulseRow> {
        service::add_pulse_at(&self.path, session, offset_s, channel, amplitude_ua, freq_hz, width_ms)
    }

    pub fn register_decoder(&self, name: &str, algorithm: &str, trained_on_session: &str, params_json: &str) -> Result<neuralsgbd_catalog::DecoderRow> {
        service::register_decoder(&self.path, name, algorithm, trained_on_session, params_json)
    }

    // ---------- Neuralink N1 + Blindsight + Multi-taxa + HNSW Cross-Subject ----------
    pub fn record_electrode_health(
        &self,
        rig_id: &str,
        channel_name: &str,
        impedance_kohm: Option<f64>,
        snr_db: Option<f64>,
        status: &str,
    ) -> Result<neuralsgbd_catalog::ElectrodeHealthRow> {
        service::record_electrode_health(&self.path, rig_id, channel_name, impedance_kohm, snr_db, status)
    }

    pub fn add_telemetry(
        &self,
        session_id: &str,
        offset_s: f64,
        temp_c: Option<f64>,
        battery_pct: Option<f64>,
        ble_packet_loss: Option<f64>,
        charging_state: &str,
    ) -> Result<neuralsgbd_catalog::DeviceTelemetryRow> {
        service::add_telemetry(&self.path, session_id, offset_s, temp_c, battery_pct, ble_packet_loss, charging_state)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn calibrate_phosphene(
        &self,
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
        service::calibrate_phosphene(
            &self.path, rig_id, channel_name, azimuth_deg, elevation_deg,
            size_deg, threshold_ua, saturation_ua, color_hint, supersedes_id,
        )
    }

    pub fn phosphene_map(&self, rig_id: &str, as_of: Option<&str>) -> Result<Vec<neuralsgbd_catalog::PhospheneRow>> {
        let cat = neuralsgbd_catalog::Catalog::open(&self.path)?;
        Ok(match as_of {
            Some(ts) => cat.list_phosphene_map_as_of(rig_id, ts)?,
            None => cat.list_phosphene_map(Some(rig_id))?,
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub fn add_psychophysics_trial(
        &self,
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
        service::add_psychophysics_trial(
            &self.path, session_id, offset_s, task_type, stimulus_json, response_json,
            correct, reaction_time_ms, bps, phosphene_map_version, decoder_id,
        )
    }

    pub fn add_session_stream(
        &self,
        session_id: &str,
        name: &str,
        modality: &str,
        sample_rate_hz: f64,
        n_channels: usize,
        metadata_json: &str,
    ) -> Result<neuralsgbd_catalog::StreamRow> {
        service::add_session_stream(&self.path, session_id, name, modality, sample_rate_hz, n_channels, metadata_json)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn write_spike_segment(
        &self,
        session_id: &str,
        seq: u64,
        start_device_ts_ns: i64,
        end_device_ts_ns: i64,
        snippet_len: usize,
        channel_names: &[String],
        channels: &[neuralsgbd_storage::ChannelSpikes],
    ) -> Result<neuralsgbd_catalog::EventSegmentRow> {
        service::write_spike_segment(
            &self.path, session_id, seq, start_device_ts_ns, end_device_ts_ns,
            snippet_len, channel_names, channels,
        )
    }

    pub fn write_stim_segment(
        &self,
        session_id: &str,
        seq: u64,
        phosphene_map_version: i64,
        electrode_area_um2: f64,
        frames: &[neuralsgbd_storage::StimFrame],
    ) -> Result<neuralsgbd_catalog::EventSegmentRow> {
        service::write_stim_segment(&self.path, session_id, seq, phosphene_map_version, electrode_area_um2, frames)
    }

    pub fn similar_cross_subject(
        &self,
        ref_session: &str,
        ref_segment_seq: u64,
        ref_window_index: usize,
        k: usize,
    ) -> Result<Vec<service::CrossSubjectHit>> {
        service::similar_cross_subject(&self.path, ref_session, ref_segment_seq, ref_window_index, k)
    }
}

impl AsRef<Path> for Database {
    fn as_ref(&self) -> &Path {
        &self.path
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tmp_db(name: &str) -> PathBuf {
        let p = std::env::temp_dir().join(format!("nsdb_wave1_{}_{}", std::process::id(), name));
        let _ = std::fs::remove_dir_all(&p);
        p
    }

    #[test]
    fn load_session_e_fast_path_e_replicacao_sharded() {
        let p_src = tmp_db("src");
        let p_dst = tmp_db("dst");
        let db = Database::open(&p_src).unwrap();

        // 1) Multi-segmento: 6s com flush a cada 2s → 3 segmentos
        let mut opts = service::IngestOpts::default();
        opts.session_id = "s-multi".into();
        opts.channels = 8;
        opts.sample_rate_hz = 250;
        opts.seconds = 6;
        opts.flush_seconds = 2;
        opts.sync_wal = false;
        let rep = db.ingest_synthetic(&opts).unwrap();
        assert_eq!(rep.segments.len(), 3);

        // load_session_signal O(N) deve concatenar os 3 segmentos corretamente
        let loaded = service::load_session_signal(&p_src, "s-multi").unwrap();
        assert_eq!(loaded.channel_names.len(), 8);
        assert_eq!(loaded.n_samples, 1500);
        assert_eq!(loaded.data.len(), 8 * 1500);
        assert_eq!(loaded.ingest_ts.len(), 1500);

        // query_windows fast path (duration == flush_seconds == 2s): 0 blocos descomprimidos!
        let qw_fast = db.query_windows("s-multi", 2.0, 2.0, 0.01).unwrap();
        assert_eq!(qw_fast.windows.len(), 3);
        assert_eq!(qw_fast.explain.blocks_read, 0, "janela==segmento deve usar zone map sem descomprimir");
        assert!(qw_fast.windows[0].mean_rms > 0.0);

        // 2) Replicação de segmentos sharded: shards 0 e 1 do mesmo seq não devem colidir no destino
        let mut sh_opts = service::IngestOpts::default();
        sh_opts.session_id = "s-shard".into();
        sh_opts.channels = 8;
        sh_opts.sample_rate_hz = 250;
        sh_opts.seconds = 2;
        sh_opts.flush_seconds = 2;
        sh_opts.shard_count = 2;
        sh_opts.sync_wal = false;
        let sh_rep = db.ingest_synthetic(&sh_opts).unwrap();
        assert_eq!(sh_rep.segments.len(), 2);

        let dst_db = Database::open(&p_dst).unwrap();
        for s in &sh_rep.segments {
            let bytes = std::fs::read(service::seg_dir(&p_src).join(&s.file_name)).unwrap();
            service::import_segment_bytes(&p_dst, &s.file_name, &bytes, "s-shard", "S01", "TEST").unwrap();
        }
        let dst_segs = dst_db.segments(Some("s-shard")).unwrap();
        assert_eq!(dst_segs.len(), 2, "ambos os shards do seq=0 devem coexistir no catálogo do peer");

        let _ = std::fs::remove_dir_all(&p_src);
        let _ = std::fs::remove_dir_all(&p_dst);
    }

    #[test]
    fn wave3_session_writer_scale_read_export_car_e_compact() {
        let p = tmp_db("wave3");
        let db = Database::open(&p).unwrap();

        // 1) SessionWriter com flush assíncrono + RingBuffer no mesmo processo
        let chs = vec!["Cz".into(), "Pz".into(), "EOG1".into()];
        let mut writer = db.open_session("s-live", "S01", "BCI", &chs, 250.0).unwrap();
        let ring = writer.ring();
        for f in 0..10u64 {
            let mut batch = Vec::with_capacity(3 * 25);
            for c in 0..3 {
                for i in 0..25 {
                    batch.push(((f * 25 + i) as i16) * (c as i16 + 1));
                }
            }
            writer.append_samples((f * 100_000_000) as i64, &batch).unwrap();
        }
        assert_eq!(ring.pushed(), 10);
        let rep = writer.finish().unwrap();
        assert_eq!(rep.frames, 10);
        assert_eq!(rep.segments.len(), 1);

        // 2) ingest_array_f32 preservando sub-µV + read_signal + CAR windows
        let sub_uv: Vec<f32> = (0..2 * 500)
            .map(|i| 0.01 * ((i % 50) as f32) + if i >= 500 { 0.5 } else { 0.0 })
            .collect();
        db.ingest_array_f32("s-scaled", "S01", "SUBUV", &["A".into(), "B".into()], 250.0, &sub_uv, 4).unwrap();
        let sig = db.read_signal("s-scaled", Some(&["A".into()]), Some(0.0), Some(1.0)).unwrap();
        assert_eq!(sig.channel_names, vec!["A"]);
        assert_eq!(sig.n_samples, 250);
        assert!((sig.data_uv[10] - 0.10).abs() < 1e-3, "sub-µV perdido: {}", sig.data_uv[10]);

        let qw_car = db.query_windows_with_opts(
            "s-live",
            &service::QueryWindowsOpts {
                duration_s: 0.5,
                step_s: 0.5,
                car: true,
                exclude_car: vec!["EOG".into()],
                ..Default::default()
            },
        ).unwrap();
        assert!(!qw_car.windows.is_empty());

        // 3) Export CSV e NPY
        let npy_path = p.join("out.npy");
        let csv_path = p.join("out.csv");
        let exp_npy = db.export_signal("s-scaled", &npy_path, None, None, None).unwrap();
        assert_eq!(exp_npy.format, "npy");
        assert!(std::fs::read(&npy_path).unwrap().starts_with(b"\x93NUMPY"));
        let exp_csv = db.export_signal("s-scaled", &csv_path, Some(&["A".into()]), None, Some(0.1)).unwrap();
        assert_eq!(exp_csv.format, "csv");
        assert!(exp_csv.samples_per_channel > 0);

        // 4) Compactação segura dos WALs
        let comp = db.compact().unwrap();
        assert_eq!(comp.wals_removed, 2);
        assert!(comp.bytes_reclaimed > 0);
        assert!(db.verify().unwrap().values().all(|v| !v.starts_with("FALHA")));

        let _ = std::fs::remove_dir_all(&p);
    }

    #[test]
    fn v04_neuralink_n1_blindsight_e_hnsw_cross_subject() {
        let p = tmp_db("v04_neuralink");
        let db = Database::open(&p).unwrap();

        // Duas sessões de sujeitos distintos para HNSW cross-subject
        let mut o1 = service::IngestOpts::default();
        o1.session_id = "n1-p01".into(); o1.subject_id = "PRIME-01".into();
        o1.channels = 8; o1.sample_rate_hz = 250; o1.seconds = 2; o1.flush_seconds = 2; o1.sync_wal = false;
        db.ingest_synthetic(&o1).unwrap();
        let mut o2 = o1.clone();
        o2.session_id = "bs-p02".into(); o2.subject_id = "BLINDSIGHT-02".into(); o2.seed = 99;
        db.ingest_synthetic(&o2).unwrap();

        // N1: saúde de eletrodo + telemetria + segmento .nse de spikes/snippets
        db.record_electrode_health("rig-8ch", "CH001", Some(1900.0), Some(1.2), "retracted").unwrap();
        db.add_telemetry("n1-p01", 1.0, Some(37.5), Some(84.0), Some(0.001), "discharging").unwrap();
        let nse = db.write_spike_segment(
            "n1-p01", 0, 0, 1_000_000_000, 4, &["CH001".into()],
            &[neuralsgbd_storage::ChannelSpikes {
                channel_idx: 0,
                timestamps_ns: vec![10_000, 20_000],
                snippets: vec![-100, -300, 100, 0, -90, -280, 95, 5],
                mean_snr: 6.2,
            }],
        ).unwrap();
        assert_eq!(nse.item_count, 2);

        // Blindsight: mapa retinotópico + multi-taxa + .nss com auditoria Shannon + 2AFC
        let ph = db.calibrate_phosphene("rig-8ch", "V1-01", 3.0, -1.5, 0.7, 20.0, Some(55.0), "white", None).unwrap();
        assert_eq!(ph.version, 1);
        db.add_session_stream("bs-p02", "camera_rgbd", "video", 60.0, 4, "{}").unwrap();
        db.add_session_stream("bs-p02", "eye_tracker", "gaze", 250.0, 2, "{}").unwrap();
        let nss = db.write_stim_segment(
            "bs-p02", 0, ph.version, 1000.0,
            &[neuralsgbd_storage::StimFrame {
                frame_idx: 0, camera_frame_id: 1, device_ts_ns: 0, ingest_ts_ns: 100,
                gaze_azimuth_deg: Some(0.5), gaze_elevation_deg: Some(0.0),
                commands: vec![neuralsgbd_storage::StimCommand {
                    channel_idx: 0, phase1_ua: -20.0, phase1_us: 200.0,
                    phase2_ua: 20.0, phase2_us: 200.0, interphase_us: 50.0,
                    freq_hz: 200.0, pulses: 4,
                }],
            }],
        ).unwrap();
        assert!(!nss.any_unsafe);
        db.add_psychophysics_trial("bs-p02", 0.5, "2afc_landolt_c", "{}", "{}", Some(true), Some(380.0), None, Some(1), None).unwrap();

        // HNSW cross-subject persistido + verify total (.nsg + .nse + .nss + WAL)
        let hits = db.similar_cross_subject("n1-p01", 0, 0, 3).unwrap();
        assert!(!hits.is_empty());
        assert!(p.join("indices").join("windows_hnsw.json").exists());
        let ver = db.verify().unwrap();
        assert!(ver.values().all(|v| !v.starts_with("FALHA")), "{ver:?}");
        assert!(ver.contains_key("nse-n1-p01-0"));
        assert!(ver.contains_key("nss-bs-p02-0"));

        let _ = std::fs::remove_dir_all(&p);
    }

    #[test]
    fn v05_pack_unpack_backup_incremental_retencao_e_auth() {
        let p = tmp_db("v05_src");
        let p_inc = tmp_db("v05_inc");
        let p_unp = tmp_db("v05_unp");
        let archive = std::env::temp_dir().join(format!("nsdb_v05_{}.nsdb", std::process::id()));
        let _ = std::fs::remove_file(&archive);

        let db = Database::open(&p).unwrap();
        let mut o = service::IngestOpts::default();
        o.session_id = "s-old".into(); o.channels = 4; o.sample_rate_hz = 250; o.seconds = 2; o.flush_seconds = 2; o.sync_wal = false;
        db.ingest_synthetic(&o).unwrap();
        std::thread::sleep(std::time::Duration::from_millis(20));
        o.session_id = "s-new".into();
        db.ingest_synthetic(&o).unwrap();

        // 1) Pack .nsdb + inspect + unpack + verify
        let pack_rep = db.pack(&archive).unwrap();
        assert!(pack_rep.files >= 3);
        let insp = service::inspect_nsdb(&archive).unwrap();
        assert_eq!(insp.files, pack_rep.files);
        let unp_rep = Database::unpack(&archive, &p_unp).unwrap();
        assert!(unp_rep.verified.values().all(|v| !v.starts_with("FALHA")));

        // 2) Backup incremental: 1ª vez full, 2ª vez pula segmentos imutáveis!
        let b1 = db.backup_incremental(&p_inc).unwrap();
        assert_eq!(b1.mode, "full");
        assert_eq!(b1.files_skipped, 0);
        let b2 = db.backup_incremental(&p_inc).unwrap();
        assert_eq!(b2.mode, "incremental");
        assert!(b2.files_skipped >= 2, "segmentos .nsg imutáveis devem ser pulados");

        // 3) Auth RBAC + audit log
        let (key_row, secret) = db.create_api_key("ci-test", neuralsgbd_catalog::Role::Ingest).unwrap();
        assert!(secret.starts_with("nsdb_"));
        assert_eq!(key_row.role, "ingest");
        let aud = db.audit_log(20, None).unwrap();
        assert!(aud.len() >= 2);

        // 4) Retenção (dry_run + real mantendo 1 sessão mais recente)
        let dry = db.apply_retention(Some(1), None, true).unwrap();
        assert_eq!(dry.sessions_pruned.len(), 1);
        let real = db.apply_retention(Some(1), None, false).unwrap();
        assert_eq!(real.sessions_pruned.len(), 1);
        assert!(real.files_removed >= 1);

        let _ = std::fs::remove_dir_all(&p);
        let _ = std::fs::remove_dir_all(&p_inc);
        let _ = std::fs::remove_dir_all(&p_unp);
        let _ = std::fs::remove_file(&archive);
    }

    #[test]
    fn v06_codecs_bids_nwb_explain_e_zone_map() {
        let p = tmp_db("v06_src");
        let p_imp = tmp_db("v06_bids_imp");
        let bids_dir = tmp_db("v06_bids_dir");
        let nwb_path = std::env::temp_dir().join(format!("nsdb_v06_{}.nwb.json", std::process::id()));
        let _ = std::fs::remove_file(&nwb_path);

        let db = Database::open(&p).unwrap();
        let mut o = service::IngestOpts::default();
        o.session_id = "s-lpc".into();
        o.subject_id = "P07".into();
        o.protocol = "BLINDSIGHT".into();
        o.channels = 4;
        o.sample_rate_hz = 250;
        o.seconds = 2;
        o.flush_seconds = 2;
        o.sync_wal = false;
        o.codec = neuralsgbd_storage::BlockCodec::Auto;
        db.ingest_synthetic(&o).unwrap();
        db.annotate("s-lpc", 0.5, "cue_flash", r#"{"ori":45}"#, None).unwrap();

        // 1) Session aggregate zone map (0 blocos descomprimidos) + EXPLAIN ANALYZE
        let zm = db.session_zone_map("s-lpc").unwrap();
        assert_eq!(zm.segments, 1);
        assert_eq!(zm.codecs, vec!["auto"]);
        assert!(zm.compression_ratio > 1.0);

        let exp = db.explain_analyze("s-lpc", &service::QueryWindowsOpts::default()).unwrap();
        assert!(exp.plan_text.contains("EXPLAIN ANALYZE"));
        assert!(exp.windows_produced >= 1);

        // 2) Codec benchmark
        let bc = db.bench_codecs(Some("s-lpc"), None).unwrap();
        assert_eq!(bc.len(), 4);

        // 3) BIDS export + BIDS import roundtrip
        let bids_rep = db.export_bids("s-lpc", &bids_dir, "ieeg").unwrap();
        assert_eq!(bids_rep.modality, "ieeg");
        assert_eq!(bids_rep.n_events, 1);
        let db2 = Database::open(&p_imp).unwrap();
        let imp_rep = db2.import_bids(&bids_dir, 4).unwrap();
        assert_eq!(imp_rep.runs_imported, 1);
        assert_eq!(imp_rep.total_events, 1);

        // 4) NWB 2.7 export
        let nwb_rep = db.export_nwb_json("s-lpc", &nwb_path).unwrap();
        assert_eq!(nwb_rep.nwb_version, "2.7.0");
        assert_eq!(nwb_rep.n_channels, 4);
        assert_eq!(nwb_rep.n_annotations, 1);

        let _ = std::fs::remove_dir_all(&p);
        let _ = std::fs::remove_dir_all(&p_imp);
        let _ = std::fs::remove_dir_all(&bids_dir);
        let _ = std::fs::remove_file(&nwb_path);
    }
}
