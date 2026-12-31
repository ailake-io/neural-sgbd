//! Segmento binário imutável de Spikes / Eventos (`.nse`, magic `"NSE1"`).
//!
//! Projetado para o modo *on-chip spike-only / threshold crossing + waveform
//! snippets* do Neuralink N1 (1.024 canais × milhões de spikes sem sobrecarregar
//! o catálogo SQLite).
//!
//! Layout:
//! `magic "NSE1" | header_len u32 LE | header JSON | blocos por canal`:
//! cada bloco guarda zone map (`channel_idx`, `spike_count`, `firing_rate_hz`,
//! `mean_snr`, `min_ts_ns`, `max_ts_ns`, `crc32`) + payload Zstd de
//! `[delta_ts_ns: i64 × count | delta_snippets: i16 × count × snippet_len]`.

use serde::{Deserialize, Serialize};
use std::fs::File;
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

pub const NSE_MAGIC: &[u8; 4] = b"NSE1";
pub const NSE_VERSION: u32 = 1;
// channel u16 | count u32 | raw_len u32 | comp_len u32 | crc u32 |
// firing_rate f32 | mean_snr f32 | min_ts i64 | max_ts i64
const NSE_BLOCK_HDR: usize = 2 + 4 + 4 + 4 + 4 + 4 + 4 + 8 + 8; // 42 bytes

fn crc32(bytes: &[u8]) -> u32 {
    let mut h = crc32fast::Hasher::new();
    h.update(bytes);
    h.finalize()
}

fn invalid(msg: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg.into())
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NseHeader {
    pub version: u32,
    pub session_id: String,
    pub seq: u64,
    pub start_device_ts_ns: i64,
    pub end_device_ts_ns: i64,
    /// Comprimento de cada waveform snippet em amostras i16 (0 = somente timestamps).
    pub snippet_len: usize,
    pub channel_names: Vec<String>,
}

#[derive(Debug, Clone)]
pub struct ChannelSpikes {
    pub channel_idx: usize,
    /// Timestamps monotônicos em ns (device clock).
    pub timestamps_ns: Vec<i64>,
    /// Snippets opcionais achatados (`timestamps_ns.len() * snippet_len` amostras i16).
    pub snippets: Vec<i16>,
    pub mean_snr: f32,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct NseBlockStats {
    pub channel_idx: usize,
    pub spike_count: usize,
    pub firing_rate_hz: f32,
    pub mean_snr: f32,
    pub min_ts_ns: i64,
    pub max_ts_ns: i64,
}

#[derive(Debug, Clone)]
pub struct NseBlockMeta {
    pub stats: NseBlockStats,
    pub raw_len: usize,
    pub comp_len: usize,
    pub crc32: u32,
    pub data_offset: u64,
}

#[derive(Debug, Clone)]
pub struct NseWriteInfo {
    pub path: PathBuf,
    pub header: NseHeader,
    pub total_spikes: usize,
    pub bytes_raw: usize,
    pub bytes_compressed: usize,
}

pub fn write_nse(
    path: impl AsRef<Path>,
    header: &NseHeader,
    channels: &[ChannelSpikes],
) -> io::Result<NseWriteInfo> {
    let path = path.as_ref().to_path_buf();
    if path.exists() {
        return Err(invalid(format!("segmento .nse já existe (imutável): {}", path.display())));
    }
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let dur_s = ((header.end_device_ts_ns - header.start_device_ts_ns) as f64 / 1e9).max(1e-6);
    let hdr_json = serde_json::to_vec(header).map_err(|e| invalid(format!("header nse: {e}")))?;

    let mut file = std::fs::OpenOptions::new().write(true).create_new(true).open(&path)?;
    file.write_all(NSE_MAGIC)?;
    file.write_all(&(hdr_json.len() as u32).to_le_bytes())?;
    file.write_all(&hdr_json)?;

    let mut comp = zstd::bulk::Compressor::new(3)
        .map_err(|e| io::Error::new(io::ErrorKind::Other, e.to_string()))?;
    let mut total_spikes = 0usize;
    let mut bytes_raw = 0usize;
    let mut bytes_compressed = 0usize;

    for ch in channels {
        let count = ch.timestamps_ns.len();
        if header.snippet_len > 0 && ch.snippets.len() != count * header.snippet_len {
            return Err(invalid(format!(
                "canal {}: snippets len {} ≠ count {} × snippet_len {}",
                ch.channel_idx,
                ch.snippets.len(),
                count,
                header.snippet_len
            )));
        }
        total_spikes += count;
        let min_ts = ch.timestamps_ns.first().copied().unwrap_or(header.start_device_ts_ns);
        let max_ts = ch.timestamps_ns.last().copied().unwrap_or(min_ts);
        let firing_rate_hz = (count as f64 / dur_s) as f32;

        // Delta-coding de timestamps i64 + delta-coding de snippets i16 → Zstd
        let raw_len = count * 8 + ch.snippets.len() * 2;
        let mut raw = Vec::with_capacity(raw_len);
        let mut prev_ts = 0i64;
        for &ts in &ch.timestamps_ns {
            let d = ts.wrapping_sub(prev_ts);
            raw.extend_from_slice(&d.to_le_bytes());
            prev_ts = ts;
        }
        if !ch.snippets.is_empty() {
            let mut prev_s = 0i16;
            for &s in &ch.snippets {
                let d = s.wrapping_sub(prev_s);
                raw.extend_from_slice(&d.to_le_bytes());
                prev_s = s;
            }
        }
        let crc = crc32(&raw);
        let compressed = comp
            .compress(&raw)
            .map_err(|e| io::Error::new(io::ErrorKind::Other, e.to_string()))?;
        bytes_raw += raw.len();
        bytes_compressed += compressed.len();

        let mut bh = [0u8; NSE_BLOCK_HDR];
        bh[0..2].copy_from_slice(&(ch.channel_idx as u16).to_le_bytes());
        bh[2..6].copy_from_slice(&(count as u32).to_le_bytes());
        bh[6..10].copy_from_slice(&(raw.len() as u32).to_le_bytes());
        bh[10..14].copy_from_slice(&(compressed.len() as u32).to_le_bytes());
        bh[14..18].copy_from_slice(&crc.to_le_bytes());
        bh[18..22].copy_from_slice(&firing_rate_hz.to_le_bytes());
        bh[22..26].copy_from_slice(&ch.mean_snr.to_le_bytes());
        bh[26..34].copy_from_slice(&min_ts.to_le_bytes());
        bh[34..42].copy_from_slice(&max_ts.to_le_bytes());
        file.write_all(&bh)?;
        file.write_all(&compressed)?;
    }
    file.sync_all()?;
    Ok(NseWriteInfo { path, header: header.clone(), total_spikes, bytes_raw, bytes_compressed })
}

pub struct NseReader {
    pub header: NseHeader,
    pub blocks: Vec<NseBlockMeta>,
    file: File,
    #[allow(dead_code)]
    path: PathBuf,
}

impl NseReader {
    pub fn open(path: impl AsRef<Path>) -> io::Result<Self> {
        let path = path.as_ref().to_path_buf();
        let mut file = File::open(&path)?;
        let file_len = file.metadata()?.len();
        let mut magic = [0u8; 4];
        file.read_exact(&mut magic)?;
        if &magic != NSE_MAGIC {
            return Err(invalid("magic NSE1 ausente"));
        }
        let mut lb = [0u8; 4];
        file.read_exact(&mut lb)?;
        let hlen = u32::from_le_bytes(lb) as usize;
        if hlen as u64 > file_len.saturating_sub(8) || hlen > 32 * 1024 * 1024 {
            return Err(invalid(format!("tamanho de header NSE1 inválido: {hlen}")));
        }
        let mut hb = vec![0u8; hlen];
        file.read_exact(&mut hb)?;
        let header: NseHeader = serde_json::from_slice(&hb).map_err(|e| invalid(format!("header nse: {e}")))?;
        let mut pos = file.stream_position()?;
        let mut blocks = Vec::new();
        let mut bh = [0u8; NSE_BLOCK_HDR];
        while pos < file_len {
            file.seek(SeekFrom::Start(pos))?;
            file.read_exact(&mut bh)?;
            let channel_idx = u16::from_le_bytes(bh[0..2].try_into().unwrap()) as usize;
            let spike_count = u32::from_le_bytes(bh[2..6].try_into().unwrap()) as usize;
            let raw_len = u32::from_le_bytes(bh[6..10].try_into().unwrap()) as usize;
            let comp_len = u32::from_le_bytes(bh[10..14].try_into().unwrap()) as usize;
            let crc = u32::from_le_bytes(bh[14..18].try_into().unwrap());
            let firing_rate_hz = f32::from_le_bytes(bh[18..22].try_into().unwrap());
            let mean_snr = f32::from_le_bytes(bh[22..26].try_into().unwrap());
            let min_ts_ns = i64::from_le_bytes(bh[26..34].try_into().unwrap());
            let max_ts_ns = i64::from_le_bytes(bh[34..42].try_into().unwrap());
            let data_offset = pos + NSE_BLOCK_HDR as u64;
            blocks.push(NseBlockMeta {
                stats: NseBlockStats {
                    channel_idx,
                    spike_count,
                    firing_rate_hz,
                    mean_snr,
                    min_ts_ns,
                    max_ts_ns,
                },
                raw_len,
                comp_len,
                crc32: crc,
                data_offset,
            });
            pos = data_offset + comp_len as u64;
        }
        Ok(Self { header, blocks, file, path })
    }

    fn read_block(&self, b: &NseBlockMeta) -> io::Result<ChannelSpikes> {
        let file_len = self.file.metadata()?.len();
        if b.data_offset.saturating_add(b.comp_len as u64) > file_len || b.raw_len > 512 * 1024 * 1024 {
            return Err(invalid("tamanho/offset de bloco NSE1 inválido"));
        }
        let mut comp = vec![0u8; b.comp_len];
        #[cfg(unix)]
        {
            use std::os::unix::fs::FileExt;
            self.file.read_exact_at(&mut comp, b.data_offset)?;
        }
        #[cfg(not(unix))]
        {
            let mut f = File::open(&self.path)?;
            f.seek(SeekFrom::Start(b.data_offset))?;
            f.read_exact(&mut comp)?;
        }
        let raw = if b.raw_len == 0 {
            Vec::new()
        } else {
            zstd::bulk::decompress(&comp, b.raw_len)
                .map_err(|e| invalid(format!("zstd nse: {e}")))?
        };
        if raw.len() != b.raw_len || crc32(&raw) != b.crc32 {
            return Err(invalid(format!("CRC/tamanho divergente no canal {} do .nse", b.stats.channel_idx)));
        }
        let count = b.stats.spike_count;
        let ts_bytes = count.checked_mul(8).ok_or_else(|| invalid("overflow spike_count no .nse"))?;
        let snip_count = count
            .checked_mul(self.header.snippet_len)
            .ok_or_else(|| invalid("overflow snippet_len no .nse"))?;
        let snip_bytes = snip_count
            .checked_mul(2)
            .ok_or_else(|| invalid("overflow snippet_bytes no .nse"))?;
        if ts_bytes.checked_add(snip_bytes) != Some(raw.len()) {
            return Err(invalid(format!("tamanho do bloco .nse incompatível com spike_count={count}")));
        }
        let mut timestamps_ns = Vec::with_capacity(count);
        let mut cur_ts = 0i64;
        for c in raw[..ts_bytes].chunks_exact(8) {
            cur_ts = cur_ts.wrapping_add(i64::from_le_bytes(c.try_into().unwrap()));
            timestamps_ns.push(cur_ts);
        }
        let mut snippets = Vec::with_capacity(snip_count);
        let mut cur_s = 0i16;
        for c in raw[ts_bytes..].chunks_exact(2) {
            cur_s = cur_s.wrapping_add(i16::from_le_bytes([c[0], c[1]]));
            snippets.push(cur_s);
        }
        Ok(ChannelSpikes {
            channel_idx: b.stats.channel_idx,
            timestamps_ns,
            snippets,
            mean_snr: b.stats.mean_snr,
        })
    }

    /// Lê apenas canais que passam no zone map (ex.: `firing_rate_hz >= 5.0` ou `mean_snr >= 4.0`).
    pub fn read_where<F: Fn(&NseBlockStats) -> bool>(&self, keep: F) -> io::Result<(Vec<ChannelSpikes>, usize)> {
        let mut out = Vec::new();
        let mut pruned = 0usize;
        for b in &self.blocks {
            if keep(&b.stats) {
                out.push(self.read_block(b)?);
            } else {
                pruned += 1;
            }
        }
        Ok((out, pruned))
    }

    pub fn verify(&self) -> io::Result<usize> {
        for b in &self.blocks {
            self.read_block(b)?;
        }
        Ok(self.blocks.len())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip_nse_com_snippets_e_pruning() {
        let p = std::env::temp_dir().join(format!("nsdb_nse_test_{}.nse", std::process::id()));
        let _ = std::fs::remove_file(&p);
        let hdr = NseHeader {
            version: NSE_VERSION,
            session_id: "n1-001".into(),
            seq: 0,
            start_device_ts_ns: 0,
            end_device_ts_ns: 1_000_000_000,
            snippet_len: 4,
            channel_names: vec!["T01-E01".into(), "T01-E02".into()],
        };
        let ch0 = ChannelSpikes {
            channel_idx: 0,
            timestamps_ns: vec![10_000_000, 50_000_000, 90_000_000],
            snippets: vec![-100, -400, 120, 10, -90, -380, 110, 5, -95, -390, 115, 8],
            mean_snr: 6.5,
        };
        let ch1 = ChannelSpikes {
            channel_idx: 1,
            timestamps_ns: vec![500_000_000],
            snippets: vec![-10, -20, 5, 0],
            mean_snr: 1.2, // thread retraído / baixo SNR
        };
        let info = write_nse(&p, &hdr, &[ch0.clone(), ch1]).unwrap();
        assert_eq!(info.total_spikes, 4);

        let reader = NseReader::open(&p).unwrap();
        assert_eq!(reader.verify().unwrap(), 2);
        let (kept, pruned) = reader.read_where(|s| s.mean_snr >= 4.0).unwrap();
        assert_eq!((kept.len(), pruned), (1, 1));
        assert_eq!(kept[0].timestamps_ns, ch0.timestamps_ns);
        assert_eq!(kept[0].snippets, ch0.snippets);
        let _ = std::fs::remove_file(&p);
    }
}
