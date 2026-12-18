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

pub mod service;

use anyhow::Result;
use std::path::{Path, PathBuf};

/// Handle de banco embutido (equivalente a uma conexão DuckDB aberta).
#[derive(Debug, Clone)]
pub struct Database {
    path: PathBuf,
}

impl Database {
    /// Abre (criando se necessário) o banco em `path` — diretório único
    /// contendo `catalog.sqlite`, `wal/` e `segments/`.
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref().to_path_buf();
        let _ = neuralsgbd_catalog::Catalog::open(&path)?;
        std::fs::create_dir_all(service::wal_dir(&path))?;
        std::fs::create_dir_all(service::seg_dir(&path))?;
        Ok(Self { path })
    }

    pub fn path(&self) -> &Path {
        &self.path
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
}

impl AsRef<Path> for Database {
    fn as_ref(&self) -> &Path {
        &self.path
    }
}
