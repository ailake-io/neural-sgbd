//! Segmento binário imutável de Padrões de Estimulação Cortical (`.nss`, magic `"NSS1"`).
//!
//! Projetado para **Neuralink Blindsight** (prótese cortical visual em V1/V2):
//! armazena frames de estimulação espaço-temporal sincronizados com câmera
//! (30–60 FPS) e *eye-tracking* (*gaze-contingent*), pré-computando **zone maps
//! eletroquímicos** (carga acumulada, densidade de carga máxima, parâmetro `k`
//! de Shannon e balanço de carga) antes de descomprimir.

use neuralsgbd_dsp::evaluate_biphasic_pulse;
use serde::{Deserialize, Serialize};
use std::fs::File;
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};

pub const NSS_MAGIC: &[u8; 4] = b"NSS1";
pub const NSS_VERSION: u32 = 1;

fn crc32(bytes: &[u8]) -> u32 {
    let mut h = crc32fast::Hasher::new();
    h.update(bytes);
    h.finalize()
}

fn invalid(msg: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg.into())
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct StimCommand {
    pub channel_idx: u16,
    /// Fase 1 (tipicamente catódica < 0) em µA e duração em µs.
    pub phase1_ua: f32,
    pub phase1_us: f32,
    /// Fase 2 (balanceamento anódico > 0) em µA e duração em µs.
    pub phase2_ua: f32,
    pub phase2_us: f32,
    pub interphase_us: f32,
    pub freq_hz: f32,
    pub pulses: u16,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct StimFrame {
    pub frame_idx: u64,
    pub camera_frame_id: u64,
    pub device_ts_ns: i64,
    pub ingest_ts_ns: i64,
    /// Direção do olhar no instante do frame (*gaze-contingent* eye-tracking).
    pub gaze_azimuth_deg: Option<f32>,
    pub gaze_elevation_deg: Option<f32>,
    pub commands: Vec<StimCommand>,
}

/// Zone map eletroquímico do segmento `.nss` (auditoria FDA sem descomprimir).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NssSafetyZoneMap {
    pub n_frames: usize,
    pub total_commands: usize,
    pub total_charge_uc: f64,
    pub max_charge_density_uc_cm2: f64,
    pub max_shannon_k: f64,
    pub any_unbalanced: bool,
    pub any_shannon_exceeded: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NssHeader {
    pub version: u32,
    pub session_id: String,
    pub seq: u64,
    pub start_device_ts_ns: i64,
    pub end_device_ts_ns: i64,
    pub phosphene_map_version: i64,
    pub electrode_area_um2: f64,
    pub safety: NssSafetyZoneMap,
    pub raw_len: usize,
    pub comp_len: usize,
    pub crc32: u32,
}

#[derive(Debug, Clone)]
pub struct NssWriteInfo {
    pub path: PathBuf,
    pub header: NssHeader,
}

pub fn write_nss(
    path: impl AsRef<Path>,
    session_id: &str,
    seq: u64,
    phosphene_map_version: i64,
    electrode_area_um2: f64,
    frames: &[StimFrame],
) -> io::Result<NssWriteInfo> {
    let path = path.as_ref().to_path_buf();
    if path.exists() {
        return Err(invalid(format!("segmento .nss já existe (imutável): {}", path.display())));
    }
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }

    let mut total_commands = 0usize;
    let mut total_charge_uc = 0.0f64;
    let mut max_density = 0.0f64;
    let mut max_k = f64::NEG_INFINITY;
    let mut any_unbalanced = false;
    let mut any_shannon_exceeded = false;

    for f in frames {
        for cmd in &f.commands {
            total_commands += 1;
            let rep = evaluate_biphasic_pulse(
                cmd.phase1_ua as f64,
                cmd.phase1_us as f64,
                cmd.phase2_ua as f64,
                cmd.phase2_us as f64,
                electrode_area_um2,
            );
            total_charge_uc += (rep.charge_phase1_nc * 1e-3) * (cmd.pulses.max(1) as f64);
            if rep.charge_density_uc_cm2 > max_density {
                max_density = rep.charge_density_uc_cm2;
            }
            if rep.shannon_k > max_k {
                max_k = rep.shannon_k;
            }
            if !rep.charge_balanced {
                any_unbalanced = true;
            }
            if !rep.safe_shannon {
                any_shannon_exceeded = true;
            }
        }
    }
    if !max_k.is_finite() {
        max_k = -99.0;
    }

    let raw = serde_json::to_vec(frames).map_err(|e| invalid(format!("payload nss: {e}")))?;
    let crc = crc32(&raw);
    let compressed = zstd::bulk::compress(&raw, 3)
        .map_err(|e| io::Error::new(io::ErrorKind::Other, e.to_string()))?;

    let start_ts = frames.first().map(|f| f.device_ts_ns).unwrap_or(0);
    let end_ts = frames.last().map(|f| f.device_ts_ns).unwrap_or(start_ts);
    let header = NssHeader {
        version: NSS_VERSION,
        session_id: session_id.to_string(),
        seq,
        start_device_ts_ns: start_ts,
        end_device_ts_ns: end_ts,
        phosphene_map_version,
        electrode_area_um2,
        safety: NssSafetyZoneMap {
            n_frames: frames.len(),
            total_commands,
            total_charge_uc,
            max_charge_density_uc_cm2: max_density,
            max_shannon_k: max_k,
            any_unbalanced,
            any_shannon_exceeded,
        },
        raw_len: raw.len(),
        comp_len: compressed.len(),
        crc32: crc,
    };
    let hdr_json = serde_json::to_vec(&header).map_err(|e| invalid(format!("header nss: {e}")))?;
    let mut file = std::fs::OpenOptions::new().write(true).create_new(true).open(&path)?;
    file.write_all(NSS_MAGIC)?;
    file.write_all(&(hdr_json.len() as u32).to_le_bytes())?;
    file.write_all(&hdr_json)?;
    file.write_all(&compressed)?;
    file.sync_all()?;
    Ok(NssWriteInfo { path, header })
}

pub struct NssReader {
    pub header: NssHeader,
    payload_offset: u64,
    path: PathBuf,
}

impl NssReader {
    pub fn open(path: impl AsRef<Path>) -> io::Result<Self> {
        let path = path.as_ref().to_path_buf();
        let mut file = File::open(&path)?;
        let file_len = file.metadata()?.len();
        let mut magic = [0u8; 4];
        file.read_exact(&mut magic)?;
        if &magic != NSS_MAGIC {
            return Err(invalid("magic NSS1 ausente"));
        }
        let mut lb = [0u8; 4];
        file.read_exact(&mut lb)?;
        let hlen = u32::from_le_bytes(lb) as usize;
        if hlen as u64 > file_len.saturating_sub(8) || hlen > 32 * 1024 * 1024 {
            return Err(invalid(format!("tamanho de header NSS1 inválido: {hlen}")));
        }
        let mut hb = vec![0u8; hlen];
        file.read_exact(&mut hb)?;
        let header: NssHeader = serde_json::from_slice(&hb).map_err(|e| invalid(format!("header nss: {e}")))?;
        let payload_offset = (8 + hlen) as u64;
        Ok(Self { header, payload_offset, path })
    }

    pub fn read_frames(&self) -> io::Result<Vec<StimFrame>> {
        use std::io::Seek;
        let mut file = File::open(&self.path)?;
        let file_len = file.metadata()?.len();
        if self.payload_offset.saturating_add(self.header.comp_len as u64) > file_len
            || self.header.raw_len > 512 * 1024 * 1024
        {
            return Err(invalid("tamanho/offset de payload NSS1 inválido"));
        }
        file.seek(io::SeekFrom::Start(self.payload_offset))?;
        let mut comp = vec![0u8; self.header.comp_len];
        file.read_exact(&mut comp)?;
        let raw = zstd::bulk::decompress(&comp, self.header.raw_len)
            .map_err(|e| invalid(format!("zstd nss: {e}")))?;
        if raw.len() != self.header.raw_len || crc32(&raw) != self.header.crc32 {
            return Err(invalid("CRC/tamanho divergente no segmento .nss"));
        }
        serde_json::from_slice(&raw).map_err(|e| invalid(format!("frames nss: {e}")))
    }

    pub fn verify(&self) -> io::Result<usize> {
        Ok(self.read_frames()?.len())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip_nss_blindsight_com_zone_map_shannon() {
        let p = std::env::temp_dir().join(format!("nsdb_nss_test_{}.nss", std::process::id()));
        let _ = std::fs::remove_file(&p);
        let frames = vec![
            StimFrame {
                frame_idx: 0,
                camera_frame_id: 100,
                device_ts_ns: 0,
                ingest_ts_ns: 500,
                gaze_azimuth_deg: Some(1.5),
                gaze_elevation_deg: Some(-0.5),
                commands: vec![
                    StimCommand {
                        channel_idx: 12,
                        phase1_ua: -25.0,
                        phase1_us: 200.0,
                        phase2_ua: 25.0,
                        phase2_us: 200.0,
                        interphase_us: 50.0,
                        freq_hz: 200.0,
                        pulses: 4,
                    },
                ],
            },
        ];
        let info = write_nss(&p, "blindsight-001", 0, 1, 1000.0, &frames).unwrap();
        assert!(!info.header.safety.any_unbalanced);
        assert!(!info.header.safety.any_shannon_exceeded);
        assert!(info.header.safety.max_shannon_k <= 1.85);

        let reader = NssReader::open(&p).unwrap();
        assert_eq!(reader.verify().unwrap(), 1);
        assert_eq!(reader.read_frames().unwrap(), frames);
        let _ = std::fs::remove_file(&p);
    }
}
