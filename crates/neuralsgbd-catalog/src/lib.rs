//! Catálogo relacional ACID (SQLite) — ADR-0002.
//!
//! Guarda sujeitos, sessões, rig de sensores/eletrodos, escalas clínicas
//! longitudinais, anotações append-only versionadas e o índice de segmentos.
//! O sinal bruto **nunca** passa por aqui: só ponteiros e zone maps.

use rusqlite::{params, Connection};
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum CatalogError {
    #[error("sqlite: {0}")]
    Sqlite(#[from] rusqlite::Error),
    #[error("json: {0}")]
    Json(#[from] serde_json::Error),
    #[error("não encontrado: {0}")]
    NotFound(String),
}

pub type Result<T> = std::result::Result<T, CatalogError>;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Subject {
    pub subject_id: String,
    pub label: String,
    pub protocol: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SessionRow {
    pub session_id: String,
    pub subject_id: String,
    pub rig_id: String,
    pub protocol: String,
    pub sample_rate_hz: f64,
    pub started_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Assessment {
    pub assessment_id: String,
    pub subject_id: String,
    pub scale: String,
    pub score: Option<f64>,
    pub assessed_at: String,
    pub metadata_json: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Annotation {
    pub annotation_id: String,
    pub session_id: String,
    pub device_ts_ns: i64,
    pub ingest_ts_ns: i64,
    pub kind: String,
    pub payload_json: String,
    pub version: i64,
    pub supersedes_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UnitRow {
    pub unit_id: String,
    pub session_id: String,
    pub channel_name: String,
    /// Área cerebral (ex.: M1, PMd, SMA, S1, VPM) — vazia = não informada.
    pub area: String,
    pub waveform_json: String,
    pub sorting_quality: Option<f64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PulseRow {
    pub pulse_id: String,
    pub session_id: String,
    pub device_ts_ns: i64,
    pub ingest_ts_ns: i64,
    pub channel_name: String,
    pub amplitude_ua: Option<f64>,
    pub freq_hz: Option<f64>,
    pub width_ms: Option<f64>,
    pub payload_json: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DecoderRow {
    pub decoder_id: String,
    pub name: String,
    /// wiener | kalman | ukf | lda | svm | custom...
    pub algorithm: String,
    pub trained_on_session: String,
    pub params_json: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SegmentRow {
    pub segment_id: String,
    pub session_id: String,
    pub subject_id: String,
    pub path: String,
    pub seq: i64,
    pub start_device_ts_ns: i64,
    pub end_device_ts_ns: i64,
    pub n_channels: i64,
    pub n_samples: i64,
    pub bytes_raw: i64,
    pub bytes_compressed: i64,
    /// Nome do arquivo (basename) p/ leitura via API/UI.
    pub file_name: String,
}

/// Saúde longitudinal de eletrodo/thread (Neuralink N1: impedância, SNR, retração).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ElectrodeHealthRow {
    pub health_id: String,
    pub rig_id: String,
    pub channel_name: String,
    pub measured_at: String,
    pub impedance_kohm: Option<f64>,
    pub snr_db: Option<f64>,
    /// `active` | `retracted` | `noisy` | `disabled`
    pub status: String,
}

/// Telemetria do implante (temperatura °C, bateria, perda de pacotes BLE).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeviceTelemetryRow {
    pub telemetry_id: String,
    pub session_id: String,
    pub device_ts_ns: i64,
    pub ingest_ts_ns: i64,
    pub temp_c: Option<f64>,
    pub battery_pct: Option<f64>,
    pub ble_packet_loss: Option<f64>,
    pub charging_state: String,
}

/// Mapa retinotópico de fosfenos em V1/V2 (Neuralink Blindsight) — append-only versionado.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PhospheneRow {
    pub map_id: String,
    pub rig_id: String,
    pub channel_name: String,
    pub azimuth_deg: f64,
    pub elevation_deg: f64,
    pub size_deg: f64,
    pub threshold_ua: f64,
    pub saturation_ua: Option<f64>,
    pub color_hint: String,
    pub version: i64,
    pub supersedes_id: Option<String>,
    pub created_at: String,
}

/// Ensaio comportamental/psicofísico (N1 cursor BPS/Fitts; Blindsight 2AFC/Snellen/Landolt C).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PsychophysicsTrialRow {
    pub trial_id: String,
    pub session_id: String,
    pub device_ts_ns: i64,
    pub ingest_ts_ns: i64,
    pub task_type: String,
    pub stimulus_json: String,
    pub response_json: String,
    pub correct: Option<bool>,
    pub reaction_time_ms: Option<f64>,
    pub bps: Option<f64>,
    pub phosphene_map_version: Option<i64>,
    pub decoder_id: Option<String>,
}

/// Stream multi-taxa dentro de uma sessão (ex.: LFP 1 kHz + spikes 20 kHz + câmera 60 Hz + eye-tracker 250 Hz).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StreamRow {
    pub stream_id: String,
    pub session_id: String,
    pub name: String,
    pub modality: String,
    pub sample_rate_hz: f64,
    pub n_channels: i64,
    pub metadata_json: String,
}

/// Índice de segmentos binários de eventos (`.nse` spikes / `.nss` estimulação Blindsight).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EventSegmentRow {
    pub segment_id: String,
    pub session_id: String,
    /// `"nse"` (spikes/snippets) ou `"nss"` (padrões de estimulação)
    pub kind: String,
    pub path: String,
    pub seq: i64,
    pub start_device_ts_ns: i64,
    pub end_device_ts_ns: i64,
    pub item_count: i64,
    pub max_shannon_k: Option<f64>,
    pub any_unsafe: bool,
    pub bytes_raw: i64,
    pub bytes_compressed: i64,
}

const SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS subjects (
    subject_id TEXT PRIMARY KEY,
    label      TEXT NOT NULL DEFAULT '',
    protocol   TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL DEFAULT (datetime('now'))
);
CREATE TABLE IF NOT EXISTS sensor_rigs (
    rig_id TEXT PRIMARY KEY,
    name   TEXT NOT NULL DEFAULT '',
    metadata_json TEXT NOT NULL DEFAULT '{}'
);
CREATE TABLE IF NOT EXISTS electrodes (
    rig_id       TEXT NOT NULL REFERENCES sensor_rigs(rig_id),
    channel_name TEXT NOT NULL,
    x_m REAL, y_m REAL, z_m REAL,
    ref_original TEXT NOT NULL DEFAULT '',
    area         TEXT NOT NULL DEFAULT '',
    PRIMARY KEY (rig_id, channel_name)
);
CREATE TABLE IF NOT EXISTS units (
    unit_id        TEXT PRIMARY KEY,
    session_id     TEXT NOT NULL REFERENCES sessions(session_id),
    channel_name   TEXT NOT NULL,
    area           TEXT NOT NULL DEFAULT '',
    waveform_json  TEXT NOT NULL DEFAULT '{}',
    sorting_quality REAL,
    created_at     TEXT NOT NULL DEFAULT (datetime('now'))
);
CREATE INDEX IF NOT EXISTS idx_units_session ON units(session_id);
CREATE TABLE IF NOT EXISTS spikes (
    spike_id     TEXT PRIMARY KEY,
    unit_id      TEXT NOT NULL REFERENCES units(unit_id),
    device_ts_ns INTEGER NOT NULL,
    ingest_ts_ns INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_spikes_unit_ts ON spikes(unit_id, device_ts_ns);
CREATE TABLE IF NOT EXISTS decoders (
    decoder_id         TEXT PRIMARY KEY,
    name               TEXT NOT NULL,
    algorithm          TEXT NOT NULL,
    trained_on_session TEXT NOT NULL REFERENCES sessions(session_id),
    params_json        TEXT NOT NULL DEFAULT '{}',
    created_at         TEXT NOT NULL DEFAULT (datetime('now'))
);
CREATE INDEX IF NOT EXISTS idx_decoders_trained ON decoders(trained_on_session);
CREATE TABLE IF NOT EXISTS stimulation_pulses (
    pulse_id      TEXT PRIMARY KEY,
    session_id    TEXT NOT NULL REFERENCES sessions(session_id),
    device_ts_ns  INTEGER NOT NULL,
    ingest_ts_ns  INTEGER NOT NULL,
    channel_name  TEXT NOT NULL,
    amplitude_uA  REAL,
    freq_hz       REAL,
    width_ms      REAL,
    payload_json  TEXT NOT NULL DEFAULT '{}'
);
CREATE INDEX IF NOT EXISTS idx_pulses_session_ts ON stimulation_pulses(session_id, device_ts_ns);
CREATE TABLE IF NOT EXISTS sessions (
    session_id     TEXT PRIMARY KEY,
    subject_id     TEXT NOT NULL REFERENCES subjects(subject_id),
    rig_id         TEXT NOT NULL REFERENCES sensor_rigs(rig_id),
    protocol       TEXT NOT NULL DEFAULT '',
    started_at     TEXT NOT NULL DEFAULT (datetime('now')),
    sample_rate_hz REAL NOT NULL,
    clock_json     TEXT NOT NULL DEFAULT '{}'
);
CREATE TABLE IF NOT EXISTS assessments (
    assessment_id TEXT PRIMARY KEY,
    subject_id    TEXT NOT NULL REFERENCES subjects(subject_id),
    scale         TEXT NOT NULL,
    score         REAL,
    assessed_at   TEXT NOT NULL DEFAULT (datetime('now')),
    metadata_json TEXT NOT NULL DEFAULT '{}'
);
CREATE INDEX IF NOT EXISTS idx_assess_subject ON assessments(subject_id, assessed_at);
CREATE TABLE IF NOT EXISTS annotations (
    annotation_id  TEXT PRIMARY KEY,
    session_id     TEXT NOT NULL REFERENCES sessions(session_id),
    device_ts_ns   INTEGER NOT NULL,
    ingest_ts_ns   INTEGER NOT NULL,
    kind           TEXT NOT NULL,
    payload_json   TEXT NOT NULL DEFAULT '{}',
    version        INTEGER NOT NULL DEFAULT 1,
    supersedes_id  TEXT REFERENCES annotations(annotation_id),
    created_at     TEXT NOT NULL DEFAULT (datetime('now'))
);
CREATE INDEX IF NOT EXISTS idx_annot_session ON annotations(session_id, device_ts_ns);
-- append-only de verdade: nem UPDATE nem DELETE tocam o histórico
CREATE TRIGGER IF NOT EXISTS annotations_no_update
BEFORE UPDATE ON annotations BEGIN SELECT RAISE(ABORT, 'annotations é append-only'); END;
CREATE TRIGGER IF NOT EXISTS annotations_no_delete
BEFORE DELETE ON annotations BEGIN SELECT RAISE(ABORT, 'annotations é append-only'); END;
CREATE TABLE IF NOT EXISTS segments (
    segment_id         TEXT PRIMARY KEY,
    session_id         TEXT NOT NULL REFERENCES sessions(session_id),
    path               TEXT NOT NULL,
    seq                INTEGER NOT NULL,
    start_device_ts_ns INTEGER NOT NULL,
    end_device_ts_ns   INTEGER NOT NULL,
    n_channels         INTEGER NOT NULL,
    n_samples          INTEGER NOT NULL,
    bytes_raw          INTEGER NOT NULL,
    bytes_compressed   INTEGER NOT NULL,
    header_json        TEXT NOT NULL DEFAULT '{}'
);
CREATE INDEX IF NOT EXISTS idx_seg_session ON segments(session_id, seq);
CREATE TABLE IF NOT EXISTS electrode_health (
    health_id      TEXT PRIMARY KEY,
    rig_id         TEXT NOT NULL REFERENCES sensor_rigs(rig_id),
    channel_name   TEXT NOT NULL,
    measured_at    TEXT NOT NULL DEFAULT (datetime('now')),
    impedance_kohm REAL,
    snr_db         REAL,
    status         TEXT NOT NULL DEFAULT 'active'
);
CREATE INDEX IF NOT EXISTS idx_elec_health ON electrode_health(rig_id, channel_name, measured_at);
CREATE TABLE IF NOT EXISTS device_telemetry (
    telemetry_id    TEXT PRIMARY KEY,
    session_id      TEXT NOT NULL REFERENCES sessions(session_id),
    device_ts_ns    INTEGER NOT NULL,
    ingest_ts_ns    INTEGER NOT NULL,
    temp_c          REAL,
    battery_pct     REAL,
    ble_packet_loss REAL,
    charging_state  TEXT NOT NULL DEFAULT 'discharging'
);
CREATE INDEX IF NOT EXISTS idx_telemetry_session ON device_telemetry(session_id, device_ts_ns);
CREATE TABLE IF NOT EXISTS phosphene_map (
    map_id         TEXT PRIMARY KEY,
    rig_id         TEXT NOT NULL REFERENCES sensor_rigs(rig_id),
    channel_name   TEXT NOT NULL,
    azimuth_deg    REAL NOT NULL,
    elevation_deg  REAL NOT NULL,
    size_deg       REAL NOT NULL DEFAULT 1.0,
    threshold_ua   REAL NOT NULL,
    saturation_ua  REAL,
    color_hint     TEXT NOT NULL DEFAULT 'white',
    version        INTEGER NOT NULL DEFAULT 1,
    supersedes_id  TEXT REFERENCES phosphene_map(map_id),
    created_at     TEXT NOT NULL DEFAULT (datetime('now'))
);
CREATE INDEX IF NOT EXISTS idx_phosphene_rig ON phosphene_map(rig_id, channel_name, version);
CREATE TRIGGER IF NOT EXISTS phosphene_map_no_update
BEFORE UPDATE ON phosphene_map BEGIN SELECT RAISE(ABORT, 'phosphene_map é append-only'); END;
CREATE TRIGGER IF NOT EXISTS phosphene_map_no_delete
BEFORE DELETE ON phosphene_map BEGIN SELECT RAISE(ABORT, 'phosphene_map é append-only'); END;
CREATE TABLE IF NOT EXISTS psychophysics_trials (
    trial_id              TEXT PRIMARY KEY,
    session_id            TEXT NOT NULL REFERENCES sessions(session_id),
    device_ts_ns          INTEGER NOT NULL,
    ingest_ts_ns          INTEGER NOT NULL,
    task_type             TEXT NOT NULL,
    stimulus_json         TEXT NOT NULL DEFAULT '{}',
    response_json         TEXT NOT NULL DEFAULT '{}',
    correct               INTEGER,
    reaction_time_ms      REAL,
    bps                   REAL,
    phosphene_map_version INTEGER,
    decoder_id            TEXT
);
CREATE INDEX IF NOT EXISTS idx_trials_session ON psychophysics_trials(session_id, device_ts_ns);
CREATE TABLE IF NOT EXISTS streams (
    stream_id      TEXT PRIMARY KEY,
    session_id     TEXT NOT NULL REFERENCES sessions(session_id),
    name           TEXT NOT NULL,
    modality       TEXT NOT NULL,
    sample_rate_hz REAL NOT NULL,
    n_channels     INTEGER NOT NULL,
    metadata_json  TEXT NOT NULL DEFAULT '{}'
);
CREATE INDEX IF NOT EXISTS idx_streams_session ON streams(session_id, name);
CREATE TABLE IF NOT EXISTS event_segments (
    segment_id         TEXT PRIMARY KEY,
    session_id         TEXT NOT NULL REFERENCES sessions(session_id),
    kind               TEXT NOT NULL,
    path               TEXT NOT NULL,
    seq                INTEGER NOT NULL,
    start_device_ts_ns INTEGER NOT NULL,
    end_device_ts_ns   INTEGER NOT NULL,
    item_count         INTEGER NOT NULL,
    max_shannon_k      REAL,
    any_unsafe         INTEGER NOT NULL DEFAULT 0,
    bytes_raw          INTEGER NOT NULL,
    bytes_compressed   INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_evseg_session ON event_segments(session_id, kind, seq);
"#;

/// Migrações aditivas idempotentes (bancos criados antes das colunas de área/thread).
fn migrate(conn: &Connection) -> Result<()> {
    let mut stmt = conn.prepare("PRAGMA table_info(electrodes)")?;
    let cols: Vec<String> = stmt.query_map([], |r| r.get::<_, String>(1))?.collect::<std::result::Result<_, _>>()?;
    if !cols.iter().any(|c| c == "area") {
        conn.execute("ALTER TABLE electrodes ADD COLUMN area TEXT NOT NULL DEFAULT ''", [])?;
    }
    if !cols.iter().any(|c| c == "thread_id") {
        conn.execute("ALTER TABLE electrodes ADD COLUMN thread_id INTEGER", [])?;
    }
    if !cols.iter().any(|c| c == "contact_idx") {
        conn.execute("ALTER TABLE electrodes ADD COLUMN contact_idx INTEGER", [])?;
    }
    if !cols.iter().any(|c| c == "surface_area_um2") {
        conn.execute("ALTER TABLE electrodes ADD COLUMN surface_area_um2 REAL NOT NULL DEFAULT 177.0", [])?;
    }
    Ok(())
}

pub struct Catalog {
    conn: Connection,
    pub path: PathBuf,
}

impl Catalog {
    pub fn open(db_dir: impl AsRef<Path>) -> Result<Self> {
        let db_dir = db_dir.as_ref();
        std::fs::create_dir_all(db_dir).map_err(|e| {
            CatalogError::Sqlite(rusqlite::Error::SqliteFailure(
                rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_CANTOPEN),
                Some(format!("criar diretório {}: {e}", db_dir.display())),
            ))
        })?;
        let path = db_dir.join("catalog.sqlite");
        let conn = Connection::open(&path)?;
        conn.busy_timeout(std::time::Duration::from_secs(10))?;
        // Inicialização concorrente (vários processos abrindo o mesmo banco):
        // retry com backoff em SQLITE_BUSY em pragmas/schema/migração.
        let mut attempt = 0u32;
        loop {
            let init = (|| -> Result<()> {
                conn.pragma_update(None, "journal_mode", "WAL")?;
                conn.pragma_update(None, "foreign_keys", "ON")?;
                conn.execute_batch(SCHEMA)?;
                migrate(&conn)
            })();
            match init {
                Ok(()) => break,
                Err(CatalogError::Sqlite(rusqlite::Error::SqliteFailure(e, _)))
                    if e.code == rusqlite::ffi::ErrorCode::DatabaseBusy && attempt < 30 =>
                {
                    attempt += 1;
                    std::thread::sleep(std::time::Duration::from_millis(50 * attempt as u64));
                }
                Err(e) => return Err(e),
            }
        }
        Ok(Self { conn, path })
    }

    pub fn open_in_memory() -> Result<Self> {
        let conn = Connection::open_in_memory()?;
        conn.pragma_update(None, "foreign_keys", "ON")?;
        conn.execute_batch(SCHEMA)?;
        migrate(&conn)?;
        Ok(Self { conn, path: PathBuf::from(":memory:") })
    }

    // ---------- subjects / rigs / sessions ----------
    pub fn upsert_subject(&self, subject_id: &str, label: &str, protocol: &str) -> Result<()> {
        self.conn.execute(
            "INSERT INTO subjects(subject_id,label,protocol) VALUES(?1,?2,?3)
             ON CONFLICT(subject_id) DO UPDATE SET label=excluded.label, protocol=excluded.protocol",
            params![subject_id, label, protocol],
        )?;
        Ok(())
    }

    pub fn list_subjects(&self) -> Result<Vec<Subject>> {
        let mut stmt = self.conn.prepare("SELECT subject_id,label,protocol FROM subjects ORDER BY subject_id")?;
        let rows = stmt.query_map([], |r| {
            Ok(Subject { subject_id: r.get(0)?, label: r.get(1)?, protocol: r.get(2)? })
        })?;
        Ok(rows.collect::<std::result::Result<Vec<_>, _>>()?)
    }

    pub fn upsert_rig(&self, rig_id: &str, name: &str, metadata_json: &str) -> Result<()> {
        self.conn.execute(
            "INSERT INTO sensor_rigs(rig_id,name,metadata_json) VALUES(?1,?2,?3)
             ON CONFLICT(rig_id) DO UPDATE SET name=excluded.name, metadata_json=excluded.metadata_json",
            params![rig_id, name, metadata_json],
        )?;
        Ok(())
    }

    pub fn add_electrode(&self, rig_id: &str, channel: &str, x: f64, y: f64, z: f64, ref_original: &str) -> Result<()> {
        self.conn.execute(
            "INSERT OR REPLACE INTO electrodes(rig_id,channel_name,x_m,y_m,z_m,ref_original) VALUES(?1,?2,?3,?4,?5,?6)",
            params![rig_id, channel, x, y, z, ref_original],
        )?;
        Ok(())
    }

    pub fn add_electrode_with_area(&self, rig_id: &str, channel: &str, x: f64, y: f64, z: f64, ref_original: &str, area: &str) -> Result<()> {
        self.conn.execute(
            "INSERT OR REPLACE INTO electrodes(rig_id,channel_name,x_m,y_m,z_m,ref_original,area) VALUES(?1,?2,?3,?4,?5,?6,?7)",
            params![rig_id, channel, x, y, z, ref_original, area],
        )?;
        Ok(())
    }

    /// Registra eletrodo de implante com hierarquia `thread_id`/`contact_idx` e
    /// área geométrica do contato (`surface_area_um2`, padrão 177 µm² p/ N1).
    #[allow(clippy::too_many_arguments)]
    pub fn add_implant_electrode(
        &self,
        rig_id: &str,
        channel: &str,
        x: f64,
        y: f64,
        z: f64,
        area: &str,
        thread_id: i64,
        contact_idx: i64,
        surface_area_um2: f64,
    ) -> Result<()> {
        self.conn.execute(
            "INSERT OR REPLACE INTO electrodes(rig_id,channel_name,x_m,y_m,z_m,ref_original,area,thread_id,contact_idx,surface_area_um2)
             VALUES(?1,?2,?3,?4,?5,'implant-ref',?6,?7,?8,?9)",
            params![rig_id, channel, x, y, z, area, thread_id, contact_idx, surface_area_um2],
        )?;
        Ok(())
    }

    // ---------- Neuralink N1 / Blindsight: saúde de eletrodo, telemetria, fosfenos, psicofísica, streams ----------
    pub fn add_electrode_health(&self, h: &ElectrodeHealthRow) -> Result<()> {
        self.conn.execute(
            "INSERT INTO electrode_health(health_id,rig_id,channel_name,measured_at,impedance_kohm,snr_db,status)
             VALUES(?1,?2,?3,COALESCE(NULLIF(?4,''), datetime('now')),?5,?6,?7)",
            params![h.health_id, h.rig_id, h.channel_name, h.measured_at, h.impedance_kohm, h.snr_db, h.status],
        )?;
        Ok(())
    }

    pub fn list_electrode_health(&self, rig_id: Option<&str>) -> Result<Vec<ElectrodeHealthRow>> {
        let mut stmt = self.conn.prepare(
            "SELECT health_id,rig_id,channel_name,measured_at,impedance_kohm,snr_db,status
             FROM electrode_health WHERE (?1 IS NULL OR rig_id=?1) ORDER BY measured_at, channel_name",
        )?;
        let rows = stmt.query_map(params![rig_id], |r| {
            Ok(ElectrodeHealthRow {
                health_id: r.get(0)?, rig_id: r.get(1)?, channel_name: r.get(2)?,
                measured_at: r.get(3)?, impedance_kohm: r.get(4)?, snr_db: r.get(5)?, status: r.get(6)?,
            })
        })?;
        Ok(rows.collect::<std::result::Result<Vec<_>, _>>()?)
    }

    pub fn add_telemetry(&self, t: &DeviceTelemetryRow) -> Result<()> {
        self.conn.execute(
            "INSERT INTO device_telemetry(telemetry_id,session_id,device_ts_ns,ingest_ts_ns,temp_c,battery_pct,ble_packet_loss,charging_state)
             VALUES(?1,?2,?3,?4,?5,?6,?7,?8)",
            params![t.telemetry_id, t.session_id, t.device_ts_ns, t.ingest_ts_ns, t.temp_c, t.battery_pct, t.ble_packet_loss, t.charging_state],
        )?;
        Ok(())
    }

    pub fn list_telemetry(&self, session_id: Option<&str>) -> Result<Vec<DeviceTelemetryRow>> {
        let mut stmt = self.conn.prepare(
            "SELECT telemetry_id,session_id,device_ts_ns,ingest_ts_ns,temp_c,battery_pct,ble_packet_loss,charging_state
             FROM device_telemetry WHERE (?1 IS NULL OR session_id=?1) ORDER BY device_ts_ns",
        )?;
        let rows = stmt.query_map(params![session_id], |r| {
            Ok(DeviceTelemetryRow {
                telemetry_id: r.get(0)?, session_id: r.get(1)?, device_ts_ns: r.get(2)?,
                ingest_ts_ns: r.get(3)?, temp_c: r.get(4)?, battery_pct: r.get(5)?,
                ble_packet_loss: r.get(6)?, charging_state: r.get(7)?,
            })
        })?;
        Ok(rows.collect::<std::result::Result<Vec<_>, _>>()?)
    }

    /// Insere calibração de fosfeno (append-only versionada com `supersedes_id`).
    pub fn add_phosphene(&self, p: &PhospheneRow) -> Result<i64> {
        let version = match &p.supersedes_id {
            None => 1,
            Some(prev) => {
                let pv: i64 = self.conn.query_row(
                    "SELECT version FROM phosphene_map WHERE map_id=?1",
                    params![prev],
                    |r| r.get(0),
                ).map_err(|_| CatalogError::NotFound(format!("phosphene {prev}")))?;
                pv + 1
            }
        };
        self.conn.execute(
            "INSERT INTO phosphene_map(map_id,rig_id,channel_name,azimuth_deg,elevation_deg,size_deg,threshold_ua,saturation_ua,color_hint,version,supersedes_id,created_at)
             VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,COALESCE(NULLIF(?12,''), datetime('now')))",
            params![
                p.map_id, p.rig_id, p.channel_name, p.azimuth_deg, p.elevation_deg, p.size_deg,
                p.threshold_ua, p.saturation_ua, p.color_hint, version, p.supersedes_id, p.created_at
            ],
        )?;
        Ok(version)
    }

    pub fn list_phosphene_map(&self, rig_id: Option<&str>) -> Result<Vec<PhospheneRow>> {
        let mut stmt = self.conn.prepare(
            "SELECT map_id,rig_id,channel_name,azimuth_deg,elevation_deg,size_deg,threshold_ua,saturation_ua,color_hint,version,supersedes_id,created_at
             FROM phosphene_map WHERE (?1 IS NULL OR rig_id=?1) ORDER BY channel_name, version",
        )?;
        let rows = stmt.query_map(params![rig_id], |r| {
            Ok(PhospheneRow {
                map_id: r.get(0)?, rig_id: r.get(1)?, channel_name: r.get(2)?,
                azimuth_deg: r.get(3)?, elevation_deg: r.get(4)?, size_deg: r.get(5)?,
                threshold_ua: r.get(6)?, saturation_ua: r.get(7)?, color_hint: r.get(8)?,
                version: r.get(9)?, supersedes_id: r.get(10)?, created_at: r.get(11)?,
            })
        })?;
        Ok(rows.collect::<std::result::Result<Vec<_>, _>>()?)
    }

    /// Mapa retinotópico vigente em `as_of` (última versão por canal até `created_at <= as_of`).
    pub fn list_phosphene_map_as_of(&self, rig_id: &str, as_of: &str) -> Result<Vec<PhospheneRow>> {
        let mut stmt = self.conn.prepare(
            "SELECT map_id,rig_id,channel_name,azimuth_deg,elevation_deg,size_deg,threshold_ua,saturation_ua,color_hint,version,supersedes_id,created_at
             FROM phosphene_map WHERE rig_id=?1 AND created_at<=?2 ORDER BY channel_name, version",
        )?;
        let rows = stmt.query_map(params![rig_id, as_of], |r| {
            Ok(PhospheneRow {
                map_id: r.get(0)?, rig_id: r.get(1)?, channel_name: r.get(2)?,
                azimuth_deg: r.get(3)?, elevation_deg: r.get(4)?, size_deg: r.get(5)?,
                threshold_ua: r.get(6)?, saturation_ua: r.get(7)?, color_hint: r.get(8)?,
                version: r.get(9)?, supersedes_id: r.get(10)?, created_at: r.get(11)?,
            })
        })?.collect::<std::result::Result<Vec<_>, _>>()?;
        let mut latest: std::collections::BTreeMap<String, PhospheneRow> = std::collections::BTreeMap::new();
        for row in rows {
            match latest.get(&row.channel_name) {
                Some(cur) if cur.version >= row.version => {}
                _ => { latest.insert(row.channel_name.clone(), row); }
            }
        }
        Ok(latest.into_values().collect())
    }

    pub fn add_psychophysics_trial(&self, t: &PsychophysicsTrialRow) -> Result<()> {
        let corr = t.correct.map(|b| if b { 1i64 } else { 0i64 });
        self.conn.execute(
            "INSERT INTO psychophysics_trials(trial_id,session_id,device_ts_ns,ingest_ts_ns,task_type,stimulus_json,response_json,correct,reaction_time_ms,bps,phosphene_map_version,decoder_id)
             VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12)",
            params![
                t.trial_id, t.session_id, t.device_ts_ns, t.ingest_ts_ns, t.task_type,
                t.stimulus_json, t.response_json, corr, t.reaction_time_ms, t.bps,
                t.phosphene_map_version, t.decoder_id
            ],
        )?;
        Ok(())
    }

    pub fn list_psychophysics_trials(&self, session_id: Option<&str>) -> Result<Vec<PsychophysicsTrialRow>> {
        let mut stmt = self.conn.prepare(
            "SELECT trial_id,session_id,device_ts_ns,ingest_ts_ns,task_type,stimulus_json,response_json,correct,reaction_time_ms,bps,phosphene_map_version,decoder_id
             FROM psychophysics_trials WHERE (?1 IS NULL OR session_id=?1) ORDER BY device_ts_ns",
        )?;
        let rows = stmt.query_map(params![session_id], |r| {
            let corr: Option<i64> = r.get(7)?;
            Ok(PsychophysicsTrialRow {
                trial_id: r.get(0)?, session_id: r.get(1)?, device_ts_ns: r.get(2)?,
                ingest_ts_ns: r.get(3)?, task_type: r.get(4)?, stimulus_json: r.get(5)?,
                response_json: r.get(6)?, correct: corr.map(|v| v != 0),
                reaction_time_ms: r.get(8)?, bps: r.get(9)?,
                phosphene_map_version: r.get(10)?, decoder_id: r.get(11)?,
            })
        })?;
        Ok(rows.collect::<std::result::Result<Vec<_>, _>>()?)
    }

    pub fn add_stream(&self, s: &StreamRow) -> Result<()> {
        self.conn.execute(
            "INSERT OR REPLACE INTO streams(stream_id,session_id,name,modality,sample_rate_hz,n_channels,metadata_json)
             VALUES(?1,?2,?3,?4,?5,?6,?7)",
            params![s.stream_id, s.session_id, s.name, s.modality, s.sample_rate_hz, s.n_channels, s.metadata_json],
        )?;
        Ok(())
    }

    pub fn list_streams(&self, session_id: Option<&str>) -> Result<Vec<StreamRow>> {
        let mut stmt = self.conn.prepare(
            "SELECT stream_id,session_id,name,modality,sample_rate_hz,n_channels,metadata_json
             FROM streams WHERE (?1 IS NULL OR session_id=?1) ORDER BY session_id, name",
        )?;
        let rows = stmt.query_map(params![session_id], |r| {
            Ok(StreamRow {
                stream_id: r.get(0)?, session_id: r.get(1)?, name: r.get(2)?,
                modality: r.get(3)?, sample_rate_hz: r.get(4)?, n_channels: r.get(5)?,
                metadata_json: r.get(6)?,
            })
        })?;
        Ok(rows.collect::<std::result::Result<Vec<_>, _>>()?)
    }

    pub fn record_event_segment(&self, e: &EventSegmentRow) -> Result<()> {
        self.conn.execute(
            "INSERT OR REPLACE INTO event_segments(segment_id,session_id,kind,path,seq,start_device_ts_ns,end_device_ts_ns,item_count,max_shannon_k,any_unsafe,bytes_raw,bytes_compressed)
             VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12)",
            params![
                e.segment_id, e.session_id, e.kind, e.path, e.seq,
                e.start_device_ts_ns, e.end_device_ts_ns, e.item_count,
                e.max_shannon_k, if e.any_unsafe { 1i64 } else { 0i64 },
                e.bytes_raw, e.bytes_compressed
            ],
        )?;
        Ok(())
    }

    pub fn list_event_segments(&self, session_id: Option<&str>, kind: Option<&str>) -> Result<Vec<EventSegmentRow>> {
        let mut stmt = self.conn.prepare(
            "SELECT segment_id,session_id,kind,path,seq,start_device_ts_ns,end_device_ts_ns,item_count,max_shannon_k,any_unsafe,bytes_raw,bytes_compressed
             FROM event_segments
             WHERE (?1 IS NULL OR session_id=?1) AND (?2 IS NULL OR kind=?2)
             ORDER BY session_id, kind, seq",
        )?;
        let rows = stmt.query_map(params![session_id, kind], |r| {
            let unsafe_i: i64 = r.get(9)?;
            Ok(EventSegmentRow {
                segment_id: r.get(0)?, session_id: r.get(1)?, kind: r.get(2)?,
                path: r.get(3)?, seq: r.get(4)?, start_device_ts_ns: r.get(5)?,
                end_device_ts_ns: r.get(6)?, item_count: r.get(7)?,
                max_shannon_k: r.get(8)?, any_unsafe: unsafe_i != 0,
                bytes_raw: r.get(10)?, bytes_compressed: r.get(11)?,
            })
        })?;
        Ok(rows.collect::<std::result::Result<Vec<_>, _>>()?)
    }

    /// Insere/atualiza eletrodos em transação única (evita N commits no SQLite).
    pub fn add_electrodes_batch(&self, rig_id: &str, electrodes: &[(&str, f64, f64, f64, &str)]) -> Result<()> {
        if electrodes.is_empty() {
            return Ok(());
        }
        self.conn.execute_batch("BEGIN IMMEDIATE")?;
        let res = (|| -> Result<()> {
            let mut stmt = self.conn.prepare_cached(
                "INSERT OR REPLACE INTO electrodes(rig_id,channel_name,x_m,y_m,z_m,ref_original) VALUES(?1,?2,?3,?4,?5,?6)",
            )?;
            for &(channel, x, y, z, ref_original) in electrodes {
                stmt.execute(params![rig_id, channel, x, y, z, ref_original])?;
            }
            Ok(())
        })();
        match res {
            Ok(()) => { self.conn.execute_batch("COMMIT")?; Ok(()) }
            Err(e) => { let _ = self.conn.execute_batch("ROLLBACK"); Err(e) }
        }
    }

    // ---------- unidades / spikes / pulsos de estimulação (protocolo ensemble) ----------
    pub fn create_unit(&self, u: &UnitRow) -> Result<()> {
        self.conn.execute(
            "INSERT INTO units(unit_id,session_id,channel_name,area,waveform_json,sorting_quality) VALUES(?1,?2,?3,?4,?5,?6)",
            params![u.unit_id, u.session_id, u.channel_name, u.area, u.waveform_json, u.sorting_quality],
        )?;
        Ok(())
    }

    pub fn get_unit(&self, unit_id: &str) -> Result<UnitRow> {
        self.conn.query_row(
            "SELECT unit_id,session_id,channel_name,area,waveform_json,sorting_quality FROM units WHERE unit_id=?1",
            params![unit_id],
            |r| Ok(UnitRow {
                unit_id: r.get(0)?, session_id: r.get(1)?, channel_name: r.get(2)?,
                area: r.get(3)?, waveform_json: r.get(4)?, sorting_quality: r.get(5)?,
            }),
        ).map_err(|_| CatalogError::NotFound(format!("unidade {unit_id}")))
    }

    pub fn list_units(&self, session_id: &str) -> Result<Vec<UnitRow>> {
        let mut stmt = self.conn.prepare(
            "SELECT unit_id,session_id,channel_name,area,waveform_json,sorting_quality FROM units WHERE session_id=?1 ORDER BY channel_name, unit_id",
        )?;
        let rows = stmt.query_map(params![session_id], |r| {
            Ok(UnitRow {
                unit_id: r.get(0)?, session_id: r.get(1)?, channel_name: r.get(2)?,
                area: r.get(3)?, waveform_json: r.get(4)?, sorting_quality: r.get(5)?,
            })
        })?;
        Ok(rows.collect::<std::result::Result<Vec<_>, _>>()?)
    }

    pub fn list_all_units(&self) -> Result<Vec<UnitRow>> {
        let mut stmt = self.conn.prepare(
            "SELECT unit_id,session_id,channel_name,area,waveform_json,sorting_quality FROM units ORDER BY session_id, channel_name, unit_id",
        )?;
        let rows = stmt.query_map([], |r| {
            Ok(UnitRow {
                unit_id: r.get(0)?, session_id: r.get(1)?, channel_name: r.get(2)?,
                area: r.get(3)?, waveform_json: r.get(4)?, sorting_quality: r.get(5)?,
            })
        })?;
        Ok(rows.collect::<std::result::Result<Vec<_>, _>>()?)
    }

    /// Insere spikes em transação única (lote de um sorter offline ou janela ao vivo).
    pub fn add_spikes(&self, unit_id: &str, device_ts_ns: &[i64], ingest_ts_ns: &[i64]) -> Result<usize> {
        if device_ts_ns.len() != ingest_ts_ns.len() {
            return Err(CatalogError::NotFound("device/ingest timestamps com comprimentos divergentes".into()));
        }
        let stamp = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH)
            .map(|t| t.as_nanos()).unwrap_or(0);
        self.conn.execute_batch("BEGIN IMMEDIATE")?;
        let result = (|| -> Result<()> {
            let mut stmt = self.conn.prepare_cached(
                "INSERT INTO spikes(spike_id,unit_id,device_ts_ns,ingest_ts_ns) VALUES(?1,?2,?3,?4)",
            )?;
            for (i, (&d, &g)) in device_ts_ns.iter().zip(ingest_ts_ns.iter()).enumerate() {
                stmt.execute(params![format!("spk-{unit_id}-{stamp}-{i}"), unit_id, d, g])?;
            }
            Ok(())
        })();
        match result {
            Ok(()) => { self.conn.execute_batch("COMMIT")?; Ok(device_ts_ns.len()) }
            Err(e) => { let _ = self.conn.execute_batch("ROLLBACK"); Err(e) }
        }
    }

    pub fn list_spikes(&self, unit_id: &str, limit: usize) -> Result<Vec<(i64, i64)>> {
        let mut stmt = self.conn.prepare(
            "SELECT device_ts_ns, ingest_ts_ns FROM spikes WHERE unit_id=?1 ORDER BY device_ts_ns LIMIT ?2",
        )?;
        let rows = stmt.query_map(params![unit_id, limit as i64], |r| Ok((r.get(0)?, r.get(1)?)))?;
        Ok(rows.collect::<std::result::Result<Vec<_>, _>>()?)
    }

    pub fn add_pulse(&self, p: &PulseRow) -> Result<()> {
        self.conn.execute(
            "INSERT INTO stimulation_pulses(pulse_id,session_id,device_ts_ns,ingest_ts_ns,channel_name,amplitude_uA,freq_hz,width_ms,payload_json)
             VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9)",
            params![p.pulse_id, p.session_id, p.device_ts_ns, p.ingest_ts_ns, p.channel_name,
                p.amplitude_ua, p.freq_hz, p.width_ms, p.payload_json],
        )?;
        Ok(())
    }

    pub fn list_pulses(&self, session_id: &str) -> Result<Vec<PulseRow>> {
        let mut stmt = self.conn.prepare(
            "SELECT pulse_id,session_id,device_ts_ns,ingest_ts_ns,channel_name,amplitude_uA,freq_hz,width_ms,payload_json
             FROM stimulation_pulses WHERE session_id=?1 ORDER BY device_ts_ns",
        )?;
        let rows = stmt.query_map(params![session_id], |r| {
            Ok(PulseRow {
                pulse_id: r.get(0)?, session_id: r.get(1)?, device_ts_ns: r.get(2)?,
                ingest_ts_ns: r.get(3)?, channel_name: r.get(4)?, amplitude_ua: r.get(5)?,
                freq_hz: r.get(6)?, width_ms: r.get(7)?, payload_json: r.get(8)?,
            })
        })?;
        Ok(rows.collect::<std::result::Result<Vec<_>, _>>()?)
    }

    pub fn list_all_pulses(&self) -> Result<Vec<PulseRow>> {
        let mut stmt = self.conn.prepare(
            "SELECT pulse_id,session_id,device_ts_ns,ingest_ts_ns,channel_name,amplitude_uA,freq_hz,width_ms,payload_json
             FROM stimulation_pulses ORDER BY session_id, device_ts_ns",
        )?;
        let rows = stmt.query_map([], |r| {
            Ok(PulseRow {
                pulse_id: r.get(0)?, session_id: r.get(1)?, device_ts_ns: r.get(2)?,
                ingest_ts_ns: r.get(3)?, channel_name: r.get(4)?, amplitude_ua: r.get(5)?,
                freq_hz: r.get(6)?, width_ms: r.get(7)?, payload_json: r.get(8)?,
            })
        })?;
        Ok(rows.collect::<std::result::Result<Vec<_>, _>>()?)
    }

    // ---------- registry de decodificadores ----------
    pub fn register_decoder(&self, d: &DecoderRow) -> Result<()> {
        self.conn.execute(
            "INSERT INTO decoders(decoder_id,name,algorithm,trained_on_session,params_json) VALUES(?1,?2,?3,?4,?5)",
            params![d.decoder_id, d.name, d.algorithm, d.trained_on_session, d.params_json],
        )?;
        Ok(())
    }

    pub fn list_decoders(&self, trained_on_session: Option<&str>) -> Result<Vec<DecoderRow>> {
        let mut stmt = self.conn.prepare(
            "SELECT decoder_id,name,algorithm,trained_on_session,params_json FROM decoders WHERE (?1 IS NULL OR trained_on_session=?1) ORDER BY created_at, decoder_id",
        )?;
        let rows = stmt.query_map(params![trained_on_session], |r| {
            Ok(DecoderRow {
                decoder_id: r.get(0)?, name: r.get(1)?, algorithm: r.get(2)?,
                trained_on_session: r.get(3)?, params_json: r.get(4)?,
            })
        })?;
        Ok(rows.collect::<std::result::Result<Vec<_>, _>>()?)
    }

    pub fn create_session(&self, s: &SessionRow, clock_json: &str) -> Result<()> {
        self.conn.execute(
            "INSERT INTO sessions(session_id,subject_id,rig_id,protocol,started_at,sample_rate_hz,clock_json)
             VALUES(?1,?2,?3,?4,COALESCE(NULLIF(?5,''), datetime('now')),?6,?7)
             ON CONFLICT(session_id) DO UPDATE SET subject_id=excluded.subject_id,
               rig_id=excluded.rig_id, sample_rate_hz=excluded.sample_rate_hz",
            params![s.session_id, s.subject_id, s.rig_id, s.protocol, s.started_at, s.sample_rate_hz, clock_json],
        )?;
        Ok(())
    }

    pub fn list_sessions(&self) -> Result<Vec<SessionRow>> {
        let mut stmt = self.conn.prepare(
            "SELECT session_id,subject_id,rig_id,protocol,COALESCE(started_at,''),sample_rate_hz FROM sessions ORDER BY started_at, session_id",
        )?;
        let rows = stmt.query_map([], |r| {
            Ok(SessionRow {
                session_id: r.get(0)?, subject_id: r.get(1)?, rig_id: r.get(2)?,
                protocol: r.get(3)?, started_at: r.get(4)?, sample_rate_hz: r.get(5)?,
            })
        })?;
        Ok(rows.collect::<std::result::Result<Vec<_>, _>>()?)
    }

    // ---------- assessments / annotations ----------
    pub fn add_assessment(&self, a: &Assessment) -> Result<()> {
        self.conn.execute(
            "INSERT OR REPLACE INTO assessments(assessment_id,subject_id,scale,score,assessed_at,metadata_json)
             VALUES(?1,?2,?3,?4,COALESCE(NULLIF(?5,''), datetime('now')),?6)",
            params![a.assessment_id, a.subject_id, a.scale, a.score, a.assessed_at, a.metadata_json],
        )?;
        Ok(())
    }

    pub fn list_assessments(&self, subject_id: Option<&str>) -> Result<Vec<Assessment>> {
        let (sql, args): (&str, Vec<Box<dyn rusqlite::ToSql>>) = match subject_id {
            Some(sid) => (
                "SELECT assessment_id,subject_id,scale,score,assessed_at,metadata_json FROM assessments WHERE subject_id=?1 ORDER BY assessed_at",
                vec![Box::new(sid.to_string())],
            ),
            None => (
                "SELECT assessment_id,subject_id,scale,score,assessed_at,metadata_json FROM assessments ORDER BY assessed_at",
                vec![],
            ),
        };
        let mut stmt = self.conn.prepare(sql)?;
        let rows = stmt.query_map(rusqlite::params_from_iter(args.iter().map(|b| b.as_ref())), |r| {
            Ok(Assessment {
                assessment_id: r.get(0)?, subject_id: r.get(1)?, scale: r.get(2)?,
                score: r.get(3)?, assessed_at: r.get(4)?, metadata_json: r.get(5)?,
            })
        })?;
        Ok(rows.collect::<std::result::Result<Vec<_>, _>>()?)
    }

    /// Insere anotação. Com `supersedes_id`, cria a próxima versão da cadeia
    /// (nunca edita a anterior — trigger append-only garante o resto).
    pub fn add_annotation(&self, a: &Annotation) -> Result<i64> {
        let version = match &a.supersedes_id {
            None => 1,
            Some(prev) => {
                let prev_version: i64 = self.conn.query_row(
                    "SELECT version FROM annotations WHERE annotation_id=?1", params![prev],
                    |r| r.get(0),
                ).map_err(|_| CatalogError::NotFound(format!("anotação {prev}")))?;
                prev_version + 1
            }
        };
        self.conn.execute(
            "INSERT INTO annotations(annotation_id,session_id,device_ts_ns,ingest_ts_ns,kind,payload_json,version,supersedes_id)
             VALUES(?1,?2,?3,?4,?5,?6,?7,?8)",
            params![a.annotation_id, a.session_id, a.device_ts_ns, a.ingest_ts_ns, a.kind, a.payload_json, version, a.supersedes_id],
        )?;
        Ok(version)
    }

    /// Insere lote de anotações em transação única (ex.: importação EDF TAL).
    pub fn add_annotations_batch(&self, annotations: &[Annotation]) -> Result<usize> {
        if annotations.is_empty() {
            return Ok(0);
        }
        self.conn.execute_batch("BEGIN IMMEDIATE")?;
        let res = (|| -> Result<()> {
            let mut insert_stmt = self.conn.prepare_cached(
                "INSERT INTO annotations(annotation_id,session_id,device_ts_ns,ingest_ts_ns,kind,payload_json,version,supersedes_id)
                 VALUES(?1,?2,?3,?4,?5,?6,?7,?8)",
            )?;
            let mut ver_stmt = self.conn.prepare_cached(
                "SELECT version FROM annotations WHERE annotation_id=?1",
            )?;
            for a in annotations {
                let version = match &a.supersedes_id {
                    None => 1,
                    Some(prev) => {
                        let prev_version: i64 = ver_stmt
                            .query_row(params![prev], |r| r.get(0))
                            .map_err(|_| CatalogError::NotFound(format!("anotação {prev}")))?;
                        prev_version + 1
                    }
                };
                insert_stmt.execute(params![
                    a.annotation_id, a.session_id, a.device_ts_ns, a.ingest_ts_ns,
                    a.kind, a.payload_json, version, a.supersedes_id
                ])?;
            }
            Ok(())
        })();
        match res {
            Ok(()) => { self.conn.execute_batch("COMMIT")?; Ok(annotations.len()) }
            Err(e) => { let _ = self.conn.execute_batch("ROLLBACK"); Err(e) }
        }
    }

    pub fn list_annotations(&self, session_id: &str) -> Result<Vec<Annotation>> {
        let mut stmt = self.conn.prepare(
            "SELECT annotation_id,session_id,device_ts_ns,ingest_ts_ns,kind,payload_json,version,supersedes_id
             FROM annotations WHERE session_id=?1 ORDER BY device_ts_ns, version",
        )?;
        let rows = stmt.query_map(params![session_id], |r| {
            Ok(Annotation {
                annotation_id: r.get(0)?, session_id: r.get(1)?, device_ts_ns: r.get(2)?,
                ingest_ts_ns: r.get(3)?, kind: r.get(4)?, payload_json: r.get(5)?,
                version: r.get(6)?, supersedes_id: r.get(7)?,
            })
        })?;
        Ok(rows.collect::<std::result::Result<Vec<_>, _>>()?)
    }

    /// Anotações vigentes em `as_of` (created_at ≤ as_of): para cada cadeia de
    /// versões, a mais recente até aquele instante. Semântica temporal sobre o
    /// histórico append-only (nada é apagado; só a visão muda).
    pub fn list_annotations_as_of(&self, session_id: &str, as_of: &str) -> Result<Vec<Annotation>> {
        let mut stmt = self.conn.prepare(
            "SELECT annotation_id,session_id,device_ts_ns,ingest_ts_ns,kind,payload_json,version,supersedes_id,created_at
             FROM annotations WHERE session_id=?1 AND created_at<=?2 ORDER BY created_at, version",
        )?;
        let rows = stmt.query_map(params![session_id, as_of], |r| {
            Ok((
                Annotation {
                    annotation_id: r.get(0)?, session_id: r.get(1)?, device_ts_ns: r.get(2)?,
                    ingest_ts_ns: r.get(3)?, kind: r.get(4)?, payload_json: r.get(5)?,
                    version: r.get(6)?, supersedes_id: r.get(7)?,
                },
                r.get::<_, String>(8)?,
            ))
        })?.collect::<std::result::Result<Vec<_>, _>>()?;
        let by_id: std::collections::HashMap<&str, &Annotation> =
            rows.iter().map(|(a, _)| (a.annotation_id.as_str(), a)).collect();
        let root_of = |a: &Annotation| -> String {
            let mut cur = a;
            let mut seen = std::collections::HashSet::new();
            while let Some(prev_id) = &cur.supersedes_id {
                if !seen.insert(cur.annotation_id.clone()) {
                    break;
                }
                match by_id.get(prev_id.as_str()) {
                    Some(prev) => cur = prev,
                    None => break,
                }
            }
            cur.annotation_id.clone()
        };
        let mut best: std::collections::HashMap<String, &Annotation> = std::collections::HashMap::new();
        for (a, _) in &rows {
            let root = root_of(a);
            let entry = best.entry(root).or_insert(a);
            if a.version > entry.version {
                *entry = a;
            }
        }
        let mut out: Vec<Annotation> = best.into_values().cloned().collect();
        out.sort_by(|x, y| (x.device_ts_ns, x.version).cmp(&(y.device_ts_ns, y.version)));
        Ok(out)
    }

    // ---------- segments ----------
    #[allow(clippy::too_many_arguments)]
    pub fn record_segment(
        &self,
        segment_id: &str, session_id: &str, path: &str, seq: u64,
        start: i64, end: i64, n_channels: usize, n_samples: usize,
        bytes_raw: usize, bytes_compressed: usize, header_json: &str,
    ) -> Result<()> {
        self.conn.execute(
            "INSERT OR REPLACE INTO segments(segment_id,session_id,path,seq,start_device_ts_ns,end_device_ts_ns,n_channels,n_samples,bytes_raw,bytes_compressed,header_json)
             VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11)",
            params![segment_id, session_id, path, seq as i64, start, end, n_channels as i64, n_samples as i64, bytes_raw as i64, bytes_compressed as i64, header_json],
        )?;
        Ok(())
    }

    pub fn list_segments(&self, session_id: Option<&str>) -> Result<Vec<SegmentRow>> {
        let sql = "SELECT s.segment_id,s.session_id,se.subject_id,s.path,s.seq,s.start_device_ts_ns,s.end_device_ts_ns,s.n_channels,s.n_samples,s.bytes_raw,s.bytes_compressed \
                   FROM segments s JOIN sessions se ON se.session_id=s.session_id ";
        let mut stmt = self.conn.prepare(&format!("{sql} WHERE (?1 IS NULL OR s.session_id=?1) ORDER BY s.session_id, s.seq"))?;
        let rows = stmt.query_map(params![session_id], |r| {
            let path: String = r.get(3)?;
            let file_name = Path::new(&path).file_name().map(|f| f.to_string_lossy().into_owned()).unwrap_or_else(|| path.clone());
            Ok(SegmentRow {
                segment_id: r.get(0)?, session_id: r.get(1)?, subject_id: r.get(2)?,
                path, seq: r.get(4)?, start_device_ts_ns: r.get(5)?, end_device_ts_ns: r.get(6)?,
                n_channels: r.get(7)?, n_samples: r.get(8)?, bytes_raw: r.get(9)?,
                bytes_compressed: r.get(10)?, file_name,
            })
        })?;
        Ok(rows.collect::<std::result::Result<Vec<_>, _>>()?)
    }

    /// Backup consistente do catálogo via `VACUUM INTO` (snapshot transacional).
    pub fn backup_to(&self, dest: &Path) -> Result<()> {
        if let Some(parent) = dest.parent() {
            std::fs::create_dir_all(parent).map_err(|e| {
                CatalogError::Sqlite(rusqlite::Error::SqliteFailure(
                    rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_CANTOPEN),
                    Some(e.to_string()),
                ))
            })?;
        }
        let _ = std::fs::remove_file(dest);
        self.conn.execute("VACUUM INTO ?1", params![dest.to_string_lossy().into_owned()])?;
        Ok(())
    }

    pub fn delete_segment(&self, segment_id: &str) -> Result<()> {
        self.conn.execute("DELETE FROM segments WHERE segment_id=?1", params![segment_id])?;
        Ok(())
    }

    pub fn counts(&self) -> Result<(i64, i64, i64)> {
        let q = |t: &str| -> Result<i64> {
            Ok(self.conn.query_row(&format!("SELECT COUNT(*) FROM {t}"), [], |r| r.get::<_, i64>(0))?)
        };
        Ok((q("subjects")?, q("sessions")?, q("segments")?))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn setup() -> Catalog {
        let c = Catalog::open_in_memory().unwrap();
        c.upsert_subject("S01", "Paciente 1", "MI_FES_STROKE").unwrap();
        c.upsert_rig("rig1", "EEG 64ch", "{}").unwrap();
        c.add_electrode("rig1", "Cz", 0.0, 0.0, 0.09, "mastoid").unwrap();
        c.create_session(&SessionRow {
            session_id: "sess1".into(), subject_id: "S01".into(), rig_id: "rig1".into(),
            protocol: "MI_FES_STROKE".into(), started_at: "2026-01-01T10:00:00".into(),
            sample_rate_hz: 1000.0,
        }, "{}").unwrap();
        c
    }

    #[test]
    fn join_longitudinal_e_anotacao_versionada() {
        let c = setup();
        c.add_assessment(&Assessment {
            assessment_id: "a1".into(), subject_id: "S01".into(), scale: "Fugl-Meyer".into(),
            score: Some(42.0), assessed_at: "2026-01-02".into(), metadata_json: "{}".into(),
        }).unwrap();
        assert_eq!(c.list_assessments(Some("S01")).unwrap()[0].score, Some(42.0));

        let v1 = c.add_annotation(&Annotation {
            annotation_id: "an1".into(), session_id: "sess1".into(), device_ts_ns: 100,
            ingest_ts_ns: 110, kind: "cue".into(), payload_json: r#"{"label":"left"}"#.into(),
            version: 0, supersedes_id: None,
        }).unwrap();
        let v2 = c.add_annotation(&Annotation {
            annotation_id: "an2".into(), session_id: "sess1".into(), device_ts_ns: 100,
            ingest_ts_ns: 115, kind: "cue".into(), payload_json: r#"{"label":"right"}"#.into(),
            version: 0, supersedes_id: Some("an1".into()),
        }).unwrap();
        assert_eq!((v1, v2), (1, 2));
        assert_eq!(c.list_annotations("sess1").unwrap().len(), 2);
    }

    #[test]
    fn unidades_spikes_e_pulsos() {
        let c = setup();
        c.upsert_rig("rig1", "EEG 64ch", "{}").unwrap();
        c.add_electrode_with_area("rig1", "M1-01", 0.1, 0.2, 0.3, "ref", "M1").unwrap();
        c.create_unit(&UnitRow {
            unit_id: "u1".into(), session_id: "sess1".into(), channel_name: "M1-01".into(),
            area: "M1".into(), waveform_json: "{\"peak_ms\":0.4}".into(), sorting_quality: Some(0.9),
        }).unwrap();
        let n = c.add_spikes("u1", &[100, 200, 300], &[110, 210, 310]).unwrap();
        assert_eq!(n, 3);
        assert_eq!(c.list_spikes("u1", 10).unwrap().len(), 3);
        assert_eq!(c.get_unit("u1").unwrap().area, "M1");
        c.add_pulse(&PulseRow {
            pulse_id: "p1".into(), session_id: "sess1".into(), device_ts_ns: 150,
            ingest_ts_ns: 160, channel_name: "S1-01".into(), amplitude_ua: Some(40.0),
            freq_hz: Some(100.0), width_ms: Some(0.2), payload_json: "{}".into(),
        }).unwrap();
        assert_eq!(c.list_pulses("sess1").unwrap().len(), 1);
    }

    #[test]
    fn anotacao_as_of_retorna_versao_vigente() {
        let c = setup();
        // inserts diretos com created_at controlado (cadeia v1 -> v2)
        for (id, ver, sup, created) in [
            ("a1", 1i64, None, "2026-01-01 10:00:00"),
            ("a2", 2i64, Some("a1"), "2026-01-02 10:00:00"),
        ] {
            c.conn.execute(
                "INSERT INTO annotations(annotation_id,session_id,device_ts_ns,ingest_ts_ns,kind,payload_json,version,supersedes_id,created_at)
                 VALUES(?1,'sess1',100,110,'cue','{}',?2,?3,?4)",
                params![id, ver, sup, created],
            ).unwrap();
        }
        let early = c.list_annotations_as_of("sess1", "2026-01-01 12:00:00").unwrap();
        assert_eq!(early.len(), 1);
        assert_eq!(early[0].annotation_id, "a1");
        let late = c.list_annotations_as_of("sess1", "2026-01-03 00:00:00").unwrap();
        assert_eq!(late.len(), 1);
        assert_eq!(late[0].annotation_id, "a2");
        assert_eq!(late[0].version, 2);
    }

    #[test]
    fn anotacao_eh_append_only_trigger() {
        let c = setup();
        c.add_annotation(&Annotation {
            annotation_id: "an1".into(), session_id: "sess1".into(), device_ts_ns: 1,
            ingest_ts_ns: 1, kind: "k".into(), payload_json: "{}".into(), version: 0,
            supersedes_id: None,
        }).unwrap();
        assert!(c.conn.execute("UPDATE annotations SET kind='x'", []).is_err());
        assert!(c.conn.execute("DELETE FROM annotations", []).is_err());
    }

    #[test]
    fn datas_vazias_usam_default_e_batch_inserts() {
        let c = Catalog::open_in_memory().unwrap();
        c.upsert_subject("S99", "S99", "TEST").unwrap();
        c.upsert_rig("rig99", "Rig", "{}").unwrap();
        c.add_electrodes_batch("rig99", &[("Fp1", 0.0, 0.0, 0.0, "ref"), ("Fp2", 0.0, 0.0, 0.0, "ref")]).unwrap();
        c.create_session(&SessionRow {
            session_id: "sess99".into(), subject_id: "S99".into(), rig_id: "rig99".into(),
            protocol: "TEST".into(), started_at: String::new(), sample_rate_hz: 250.0,
        }, "{}").unwrap();
        let sessions = c.list_sessions().unwrap();
        assert!(!sessions[0].started_at.is_empty(), "started_at vazio deveria receber datetime('now')");

        c.add_assessment(&Assessment {
            assessment_id: "as99".into(), subject_id: "S99".into(), scale: "ASIA".into(),
            score: Some(80.0), assessed_at: String::new(), metadata_json: "{}".into(),
        }).unwrap();
        let assesses = c.list_assessments(Some("S99")).unwrap();
        assert!(!assesses[0].assessed_at.is_empty(), "assessed_at vazio deveria receber datetime('now')");

        let n = c.add_annotations_batch(&[
            Annotation {
                annotation_id: "b1".into(), session_id: "sess99".into(), device_ts_ns: 10,
                ingest_ts_ns: 12, kind: "cue".into(), payload_json: "{}".into(), version: 0, supersedes_id: None,
            },
            Annotation {
                annotation_id: "b2".into(), session_id: "sess99".into(), device_ts_ns: 10,
                ingest_ts_ns: 15, kind: "cue".into(), payload_json: "{}".into(), version: 0, supersedes_id: Some("b1".into()),
            },
        ]).unwrap();
        assert_eq!(n, 2);
        let anns = c.list_annotations("sess99").unwrap();
        assert_eq!(anns.len(), 2);
        assert_eq!(anns[1].version, 2);
    }

    #[test]
    fn neuralink_n1_e_blindsight_catalogo() {
        let c = setup();
        c.add_implant_electrode("rig1", "T01-E01", 0.01, 0.02, 0.03, "M1", 1, 1, 177.0).unwrap();
        c.add_electrode_health(&ElectrodeHealthRow {
            health_id: "h1".into(), rig_id: "rig1".into(), channel_name: "T01-E01".into(),
            measured_at: "2026-02-01 10:00:00".into(), impedance_kohm: Some(420.0), snr_db: Some(12.5),
            status: "active".into(),
        }).unwrap();
        c.add_electrode_health(&ElectrodeHealthRow {
            health_id: "h2".into(), rig_id: "rig1".into(), channel_name: "T01-E01".into(),
            measured_at: "2026-03-01 10:00:00".into(), impedance_kohm: Some(1850.0), snr_db: Some(1.1),
            status: "retracted".into(),
        }).unwrap();
        assert_eq!(c.list_electrode_health(Some("rig1")).unwrap().len(), 2);

        c.add_telemetry(&DeviceTelemetryRow {
            telemetry_id: "tel1".into(), session_id: "sess1".into(), device_ts_ns: 1000,
            ingest_ts_ns: 1050, temp_c: Some(37.4), battery_pct: Some(88.0),
            ble_packet_loss: Some(0.002), charging_state: "discharging".into(),
        }).unwrap();
        assert_eq!(c.list_telemetry(Some("sess1")).unwrap().len(), 1);

        // Blindsight phosphene_map append-only + AS OF + triggers
        let v1 = c.add_phosphene(&PhospheneRow {
            map_id: "ph1".into(), rig_id: "rig1".into(), channel_name: "V1-01".into(),
            azimuth_deg: 2.5, elevation_deg: -1.0, size_deg: 0.8, threshold_ua: 18.0,
            saturation_ua: Some(60.0), color_hint: "white".into(), version: 0,
            supersedes_id: None, created_at: "2026-02-01 10:00:00".into(),
        }).unwrap();
        let v2 = c.add_phosphene(&PhospheneRow {
            map_id: "ph2".into(), rig_id: "rig1".into(), channel_name: "V1-01".into(),
            azimuth_deg: 2.6, elevation_deg: -1.0, size_deg: 0.9, threshold_ua: 22.0,
            saturation_ua: Some(65.0), color_hint: "white".into(), version: 0,
            supersedes_id: Some("ph1".into()), created_at: "2026-03-01 10:00:00".into(),
        }).unwrap();
        assert_eq!((v1, v2), (1, 2));
        assert!(c.conn.execute("UPDATE phosphene_map SET threshold_ua=99", []).is_err());
        assert!(c.conn.execute("DELETE FROM phosphene_map", []).is_err());
        let early = c.list_phosphene_map_as_of("rig1", "2026-02-15 00:00:00").unwrap();
        assert_eq!(early.len(), 1);
        assert_eq!(early[0].threshold_ua, 18.0);
        let late = c.list_phosphene_map_as_of("rig1", "2026-04-01 00:00:00").unwrap();
        assert_eq!(late[0].threshold_ua, 22.0);

        c.add_psychophysics_trial(&PsychophysicsTrialRow {
            trial_id: "tr1".into(), session_id: "sess1".into(), device_ts_ns: 5000,
            ingest_ts_ns: 5010, task_type: "2afc_orientation".into(),
            stimulus_json: r#"{"angle_deg":45}"#.into(), response_json: r#"{"choice":45}"#.into(),
            correct: Some(true), reaction_time_ms: Some(420.0), bps: Some(7.8),
            phosphene_map_version: Some(2), decoder_id: None,
        }).unwrap();
        assert_eq!(c.list_psychophysics_trials(Some("sess1")).unwrap().len(), 1);

        c.add_stream(&StreamRow {
            stream_id: "st1".into(), session_id: "sess1".into(), name: "camera_rgbd".into(),
            modality: "video".into(), sample_rate_hz: 60.0, n_channels: 4, metadata_json: "{}".into(),
        }).unwrap();
        assert_eq!(c.list_streams(Some("sess1")).unwrap().len(), 1);

        c.record_event_segment(&EventSegmentRow {
            segment_id: "nss-sess1-0".into(), session_id: "sess1".into(), kind: "nss".into(),
            path: "segments/sess1_000000.nss".into(), seq: 0, start_device_ts_ns: 0,
            end_device_ts_ns: 1000, item_count: 60, max_shannon_k: Some(1.12), any_unsafe: false,
            bytes_raw: 4000, bytes_compressed: 900,
        }).unwrap();
        assert_eq!(c.list_event_segments(Some("sess1"), Some("nss")).unwrap().len(), 1);
    }
}
