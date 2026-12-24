//! Interoperabilidade BIDS (Brain Imaging Data Structure v1.9 — EEG-BIDS e iEEG-BIDS).
//!
//! Exporta e descobre diretórios BIDS com:
//! - `dataset_description.json`
//! - `participants.tsv`
//! - `sub-<id>/ses-<id>/{eeg|ieeg}/sub-<id>_ses-<id>_task-<task>_{eeg|ieeg}.edf`
//! - `*_channels.tsv`, `*_events.tsv`, `*_{eeg|ieeg}.json`, `*_electrodes.tsv`

use crate::edf::write_edf;
use serde::{Deserialize, Serialize};
use std::io;
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BidsExportSpec {
    pub subject_id: String,
    pub session_id: String,
    pub task_name: String,
    /// `"eeg"` ou `"ieeg"`
    pub modality: String,
    pub sample_rate_hz: f64,
    pub power_line_hz: f64,
    pub channel_names: Vec<String>,
    /// Eventos: `(onset_s, duration_s, trial_type, extra_json)`
    pub events: Vec<(f64, f64, String, String)>,
    /// Eletrodos 3D opcionais: `(name, x_mm, y_mm, z_mm, area)`
    pub electrodes: Vec<(String, f64, f64, f64, String)>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BidsExportReport {
    pub bids_dir: String,
    pub modality: String,
    pub edf_path: String,
    pub channels_tsv: String,
    pub events_tsv: String,
    pub sidecar_json: String,
    pub electrodes_tsv: Option<String>,
    pub n_channels: usize,
    pub n_samples: usize,
    pub n_events: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BidsDiscoveredRun {
    pub subject_id: String,
    pub session_id: String,
    pub task_name: String,
    pub modality: String,
    pub data_file: PathBuf,
    pub events_tsv: Option<PathBuf>,
    pub electrodes_tsv: Option<PathBuf>,
}

fn sanitize_bids_label(s: &str) -> String {
    let cleaned: String = s
        .chars()
        .filter(|c| c.is_ascii_alphanumeric())
        .collect();
    if cleaned.is_empty() { "01".into() } else { cleaned }
}

/// Exporta uma sessão neural para um diretório BIDS v1.9 válido (EEG-BIDS ou iEEG-BIDS).
pub fn write_bids_session(
    bids_dir: impl AsRef<Path>,
    spec: &BidsExportSpec,
    data_i16: &[i16],
) -> io::Result<BidsExportReport> {
    let root = bids_dir.as_ref();
    let modality = match spec.modality.to_ascii_lowercase().as_str() {
        "ieeg" | "ecog" | "seeg" | "n1" => "ieeg",
        _ => "eeg",
    };
    let sub = sanitize_bids_label(&spec.subject_id);
    let ses = sanitize_bids_label(&spec.session_id);
    let task = sanitize_bids_label(&spec.task_name);

    let mod_dir = root.join(format!("sub-{sub}")).join(format!("ses-{ses}")).join(modality);
    std::fs::create_dir_all(&mod_dir)?;

    // 1) dataset_description.json (cria se ainda não existir)
    let desc_path = root.join("dataset_description.json");
    if !desc_path.exists() {
        let desc = serde_json::json!({
            "Name": "Neural-SGBD BIDS Export",
            "BIDSVersion": "1.9.0",
            "DatasetType": "raw",
            "GeneratedBy": [{"Name": "Neural-SGBD", "Version": env!("CARGO_PKG_VERSION")}]
        });
        std::fs::write(&desc_path, serde_json::to_string_pretty(&desc).unwrap())?;
    }

    // 2) participants.tsv (append se sujeito ainda não listado)
    let part_path = root.join("participants.tsv");
    let sub_key = format!("sub-{sub}");
    let existing = std::fs::read_to_string(&part_path).unwrap_or_else(|_| "participant_id\toriginal_id\n".into());
    if !existing.lines().any(|l| l.starts_with(&format!("{sub_key}\t"))) {
        let updated = format!("{existing}{sub_key}\t{}\n", spec.subject_id);
        std::fs::write(&part_path, updated)?;
    }

    let prefix = format!("sub-{sub}_ses-{ses}_task-{task}");
    let edf_path = mod_dir.join(format!("{prefix}_{modality}.edf"));
    write_edf(
        &edf_path,
        &spec.subject_id,
        &spec.session_id,
        &spec.channel_names,
        spec.sample_rate_hz,
        data_i16,
    )?;

    // 3) *_channels.tsv
    let ch_tsv = mod_dir.join(format!("{prefix}_channels.tsv"));
    let ch_type = if modality == "ieeg" { "SEEG" } else { "EEG" };
    let mut ch_buf = String::from("name\ttype\tunits\tsampling_frequency\tstatus\n");
    for name in &spec.channel_names {
        let t = if name.to_ascii_uppercase().starts_with("EOG") { "EOG" } else { ch_type };
        ch_buf.push_str(&format!("{name}\t{t}\tuV\t{}\tgood\n", spec.sample_rate_hz));
    }
    std::fs::write(&ch_tsv, ch_buf)?;

    // 4) *_events.tsv
    let ev_tsv = mod_dir.join(format!("{prefix}_events.tsv"));
    let mut ev_buf = String::from("onset\tduration\ttrial_type\tvalue\n");
    for (onset, dur, kind, val) in &spec.events {
        let clean_val = val.replace(['\t', '\n', '\r'], " ");
        ev_buf.push_str(&format!("{onset:.6}\t{dur:.6}\t{kind}\t{clean_val}\n"));
    }
    std::fs::write(&ev_tsv, ev_buf)?;

    // 5) *_{eeg|ieeg}.json sidecar
    let sidecar = mod_dir.join(format!("{prefix}_{modality}.json"));
    let n_samples = data_i16.len() / spec.channel_names.len().max(1);
    let sidecar_val = serde_json::json!({
        "TaskName": spec.task_name,
        "SamplingFrequency": spec.sample_rate_hz,
        "PowerLineFrequency": spec.power_line_hz,
        "RecordingDuration": n_samples as f64 / spec.sample_rate_hz.max(1.0),
        "RecordingType": "continuous",
        "SoftwareFilters": "n/a",
        "EEGReference": "n/a",
        "ChannelCount": spec.channel_names.len(),
    });
    std::fs::write(&sidecar, serde_json::to_string_pretty(&sidecar_val).unwrap())?;

    // 6) *_electrodes.tsv (quando houver coordenadas 3D)
    let electrodes_tsv = if !spec.electrodes.is_empty() {
        let el_path = mod_dir.join(format!("sub-{sub}_ses-{ses}_electrodes.tsv"));
        let mut el_buf = String::from("name\tx\ty\tz\tsize\tmaterial\tgroup\n");
        for (name, x, y, z, area) in &spec.electrodes {
            let grp = if area.is_empty() { "n/a" } else { area.as_str() };
            el_buf.push_str(&format!("{name}\t{x:.4}\t{y:.4}\t{z:.4}\tn/a\tn/a\t{grp}\n"));
        }
        std::fs::write(&el_path, el_buf)?;
        Some(el_path.display().to_string())
    } else {
        None
    };

    Ok(BidsExportReport {
        bids_dir: root.display().to_string(),
        modality: modality.into(),
        edf_path: edf_path.display().to_string(),
        channels_tsv: ch_tsv.display().to_string(),
        events_tsv: ev_tsv.display().to_string(),
        sidecar_json: sidecar.display().to_string(),
        electrodes_tsv,
        n_channels: spec.channel_names.len(),
        n_samples,
        n_events: spec.events.len(),
    })
}

/// Descobre recursivamente arquivos `.edf`/`.bdf` dentro de uma árvore BIDS
/// (EEG-BIDS / iEEG-BIDS) junto com seus `*_events.tsv` e `*_electrodes.tsv`.
pub fn discover_bids_runs(bids_dir: impl AsRef<Path>) -> io::Result<Vec<BidsDiscoveredRun>> {
    let mut out = Vec::new();
    fn walk(dir: &Path, out: &mut Vec<BidsDiscoveredRun>) -> io::Result<()> {
        let mut entries: Vec<_> = std::fs::read_dir(dir)?.flatten().collect();
        entries.sort_by_key(|e| e.file_name());
        for e in entries {
            let p = e.path();
            if p.is_dir() {
                walk(&p, out)?;
                continue;
            }
            let ext = p.extension().and_then(|s| s.to_str()).unwrap_or("").to_ascii_lowercase();
            if ext != "edf" && ext != "bdf" {
                continue;
            }
            let fname = p.file_stem().and_then(|s| s.to_str()).unwrap_or("");
            let mut sub = "S01".to_string();
            let mut ses = "01".to_string();
            let mut task = "BIDS".to_string();
            for part in fname.split('_') {
                if let Some(v) = part.strip_prefix("sub-") { sub = v.to_string(); }
                else if let Some(v) = part.strip_prefix("ses-") { ses = v.to_string(); }
                else if let Some(v) = part.strip_prefix("task-") { task = v.to_string(); }
            }
            let modality = p
                .parent()
                .and_then(|d| d.file_name())
                .and_then(|n| n.to_str())
                .unwrap_or("eeg")
                .to_string();
            // Procura *_events.tsv correspondente
            let base_prefix = fname
                .strip_suffix("_eeg")
                .or_else(|| fname.strip_suffix("_ieeg"))
                .unwrap_or(fname);
            let ev_cand = p.with_file_name(format!("{base_prefix}_events.tsv"));
            let events_tsv = ev_cand.exists().then_some(ev_cand);
            // Procura *_electrodes.tsv na mesma pasta
            let electrodes_tsv = p.parent().and_then(|d| {
                std::fs::read_dir(d).ok()?.flatten().find_map(|f| {
                    let fp = f.path();
                    fp.file_name()?.to_str()?.ends_with("_electrodes.tsv").then_some(fp)
                })
            });
            let session_id = format!("sub-{sub}_ses-{ses}_task-{task}");
            out.push(BidsDiscoveredRun {
                subject_id: sub,
                session_id,
                task_name: task,
                modality,
                data_file: p,
                events_tsv,
                electrodes_tsv,
            });
        }
        Ok(())
    }
    walk(bids_dir.as_ref(), &mut out)?;
    Ok(out)
}

/// Faz parse de um arquivo BIDS `*_events.tsv` retornando `(onset_s, duration_s, trial_type, value)`.
pub fn parse_bids_events_tsv(path: impl AsRef<Path>) -> io::Result<Vec<(f64, f64, String, String)>> {
    let text = std::fs::read_to_string(path.as_ref())?;
    let mut lines = text.lines();
    let Some(header) = lines.next() else { return Ok(Vec::new()); };
    let cols: Vec<&str> = header.split('\t').map(|s| s.trim()).collect();
    let idx = |name: &str| cols.iter().position(|&c| c.eq_ignore_ascii_case(name));
    let i_onset = idx("onset").unwrap_or(0);
    let i_dur = idx("duration");
    let i_type = idx("trial_type");
    let i_val = idx("value");
    let mut out = Vec::new();
    for line in lines {
        if line.trim().is_empty() { continue; }
        let parts: Vec<&str> = line.split('\t').collect();
        let onset: f64 = parts.get(i_onset).and_then(|s| s.trim().parse().ok()).unwrap_or(0.0);
        let dur: f64 = i_dur.and_then(|i| parts.get(i)).and_then(|s| s.trim().parse().ok()).unwrap_or(0.0);
        let kind = i_type
            .and_then(|i| parts.get(i))
            .map(|s| s.trim())
            .filter(|s| !s.is_empty() && *s != "n/a")
            .unwrap_or("event")
            .to_string();
        let val = i_val
            .and_then(|i| parts.get(i))
            .map(|s| s.trim())
            .filter(|s| !s.is_empty() && *s != "n/a")
            .unwrap_or("{}")
            .to_string();
        out.push((onset, dur, kind, val));
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bids_export_discover_e_events_roundtrip() {
        let dir = std::env::temp_dir().join(format!("nsdb_bids_test_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let spec = BidsExportSpec {
            subject_id: "P01".into(),
            session_id: "day01".into(),
            task_name: "blindsight".into(),
            modality: "ieeg".into(),
            sample_rate_hz: 250.0,
            power_line_hz: 60.0,
            channel_names: vec!["V1-01".into(), "V1-02".into()],
            events: vec![(0.5, 0.2, "stim_bar".into(), r#"{"angle":45}"#.into())],
            electrodes: vec![("V1-01".into(), 1.2, -3.4, 0.5, "V1".into())],
        };
        let data = vec![100i16; 2 * 500];
        let rep = write_bids_session(&dir, &spec, &data).unwrap();
        assert_eq!(rep.modality, "ieeg");
        assert!(Path::new(&rep.edf_path).exists());
        assert!(rep.electrodes_tsv.is_some());

        let runs = discover_bids_runs(&dir).unwrap();
        assert_eq!(runs.len(), 1);
        assert_eq!(runs[0].subject_id, "P01");
        assert_eq!(runs[0].modality, "ieeg");
        let evs = parse_bids_events_tsv(runs[0].events_tsv.as_ref().unwrap()).unwrap();
        assert_eq!(evs.len(), 1);
        assert_eq!(evs[0].2, "stim_bar");

        let _ = std::fs::remove_dir_all(&dir);
    }
}
