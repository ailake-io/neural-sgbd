//! Segmentos imutáveis `.nsg` (docs/SPEC.md §2): header JSON + um bloco por
//! canal com Delta(i16)→Zstd, CRC32 do payload descomprimido e zone map.
//!
//! O leitor resolve pruning **só com o índice de blocos em memória** (construído
//! a partir dos cabeçalhos de bloco): bloco podado nunca é descomprimido.

use neuralsgbd_core::{ChannelStats, ClockSync, SignalChunk};
use neuralsgbd_dsp::channel_stats;
use serde::{Deserialize, Serialize};
use std::fs::File;
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

pub const SEGMENT_MAGIC: &[u8; 4] = b"NSG1";
pub const SEGMENT_VERSION: u32 = 1;
/// Tamanho fixo do cabeçalho de bloco em disco:
/// channel u16 | n_samples u32 | raw_len u32 | comp_len u32 | crc u32 |
/// rms f32 | p2p i32 | clipping f32 | flatline u8 | ln50 f32 | ln60 f32 | bp[5] f32
const BLOCK_HEADER_LEN: usize = 2 + 4 + 4 + 4 + 4 + 4 + 4 + 4 + 1 + 4 + 4 + 20;

fn crc32(bytes: &[u8]) -> u32 {
    let mut h = crc32fast::Hasher::new();
    h.update(bytes);
    h.finalize()
}

fn io_invalid(msg: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg.into())
}

/// Codificação preditiva Delta com aritmética wrapping (exata para qualquer
/// sequência i16: `decode(encode(x)) == x` módulo 2^16, que é a identidade em i16).
pub fn delta_encode(samples: &[i16]) -> Vec<i16> {
    let mut out = vec![0i16; samples.len()];
    if samples.is_empty() {
        return out;
    }
    #[cfg(target_arch = "x86_64")]
    if std::is_x86_feature_detected!("avx2") {
        // SAFETY: detectado em runtime; loads/stores unaligned dentro dos slices.
        unsafe { delta_encode_avx2(samples, &mut out) };
        return out;
    }
    let mut prev: i16 = 0;
    for (i, &x) in samples.iter().enumerate() {
        out[i] = x.wrapping_sub(prev);
        prev = x;
    }
    out
}

/// Delta vetorizado: `out[i] = x[i] - x[i-1]` é um sub epi16 de loads deslocados
/// de 1 elemento — paraleliza perfeitamente (sem dependência entre lanes).
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
unsafe fn delta_encode_avx2(samples: &[i16], out: &mut [i16]) {
    use std::arch::x86_64::*;
    out[0] = samples[0];
    let n = samples.len();
    let mut i = 1usize;
    // __m256i = 16×i16 por registrador
    while i + 16 <= n {
        let cur = _mm256_loadu_si256(samples.as_ptr().add(i) as *const __m256i);
        let prev = _mm256_loadu_si256(samples.as_ptr().add(i - 1) as *const __m256i);
        let d = _mm256_sub_epi16(cur, prev);
        _mm256_storeu_si256(out.as_mut_ptr().add(i) as *mut __m256i, d);
        i += 16;
    }
    while i < n {
        out[i] = samples[i].wrapping_sub(samples[i - 1]);
        i += 1;
    }
}

pub fn delta_decode(deltas: &[i16]) -> Vec<i16> {
    let mut out = Vec::with_capacity(deltas.len());
    let mut cur: i16 = 0;
    for &d in deltas {
        cur = cur.wrapping_add(d);
        out.push(cur);
    }
    out
}

fn i16s_to_le_bytes(v: &[i16]) -> Vec<u8> {
    let mut b = Vec::with_capacity(v.len() * 2);
    for &x in v {
        b.extend_from_slice(&x.to_le_bytes());
    }
    b
}

fn le_bytes_to_i16s(b: &[u8]) -> Vec<i16> {
    b.chunks_exact(2).map(|c| i16::from_le_bytes([c[0], c[1]])).collect()
}

fn default_shard_count() -> u32 { 1 }

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SegmentHeader {
    pub version: u32,
    pub session_id: String,
    pub seq: u64,
    pub start_device_ts_ns: i64,
    pub end_device_ts_ns: i64,
    pub start_ingest_ts_ns: i64,
    pub n_channels: usize,
    pub channel_names: Vec<String>,
    #[serde(default)]
    pub missing_channels: Vec<String>,
    #[serde(default = "default_shard_count")]
    pub shard_index: u32,
    #[serde(default = "default_shard_count")]
    pub shard_count: u32,
    pub sample_rate_hz: f64,
    pub n_samples_per_channel: usize,
    pub clock: ClockSync,
    pub created_at_unix: i64,
}

#[derive(Debug, Clone)]
pub struct SegmentInfo {
    pub path: PathBuf,
    pub header: SegmentHeader,
    pub block_stats: Vec<ChannelStats>,
    pub bytes_raw: usize,
    pub bytes_compressed: usize,
}

impl SegmentInfo {
    pub fn compression_ratio(&self) -> f64 {
        if self.bytes_compressed == 0 {
            0.0
        } else {
            self.bytes_raw as f64 / self.bytes_compressed as f64
        }
    }
}

struct Prepared {
    stats: ChannelStats,
    raw_len: usize,
    crc: u32,
    compressed: Vec<u8>,
}

fn prepare_block(chunk: &SignalChunk, c: usize) -> io::Result<Prepared> {
    let samples = chunk.channel(c);
    let stats = channel_stats(samples, chunk.sample_rate_hz);
    let delta = delta_encode(samples);
    let raw = i16s_to_le_bytes(&delta);
    // nível adaptativo: bloco grande (alta taxa) → Zstd-1 (vazão);
    // bloco pequeno → Zstd-3 (razão). Sem perda em ambos os casos.
    let level = if raw.len() >= 4 * 1024 * 1024 { 1 } else { 3 };
    let compressed = zstd::encode_all(raw.as_slice(), level)
        .map_err(|e| io::Error::new(io::ErrorKind::Other, e.to_string()))?;
    Ok(Prepared { stats, raw_len: raw.len(), crc: crc32(&raw), compressed })
}

/// Escreve um `SignalChunk` como segmento imutável. Falha se `path` já existir
/// (segmentos nunca são sobrescritos — invariante do projeto).
pub fn write_segment(
    path: impl AsRef<Path>,
    seq: u64,
    chunk: &SignalChunk,
    clock: ClockSync,
) -> io::Result<SegmentInfo> {
    let path = path.as_ref().to_path_buf();
    if path.exists() {
        return Err(io_invalid(format!("segmento já existe (imutável): {}", path.display())));
    }
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let header = SegmentHeader {
        version: SEGMENT_VERSION,
        session_id: chunk.session_id.clone(),
        seq,
        start_device_ts_ns: chunk.start_device_ts_ns,
        end_device_ts_ns: chunk.end_device_ts_ns,
        start_ingest_ts_ns: chunk.start_ingest_ts_ns,
        n_channels: chunk.n_channels(),
        channel_names: chunk.channel_names.clone(),
        missing_channels: chunk.missing_channels.clone(),
        shard_index: chunk.shard_index,
        shard_count: chunk.shard_count.max(1),
        sample_rate_hz: chunk.sample_rate_hz,
        n_samples_per_channel: chunk.n_samples_per_channel(),
        clock,
        created_at_unix: unix_now(),
    };
    let header_json = serde_json::to_vec(&header)
        .map_err(|e| io_invalid(format!("header: {e}")))?;

    // Prepara os blocos em paralelo (stats + Delta + Zstd são CPU-bound e
    // independentes por canal); a escrita em disco permanece sequencial/ordenada.
    let nch = chunk.n_channels();
    let prepared: Vec<Prepared> = {
        let workers = std::thread::available_parallelism().map(|n| n.get()).unwrap_or(1).min(nch.max(1));
        if workers <= 1 || nch < 8 {
            (0..nch).map(|c| prepare_block(chunk, c)).collect::<io::Result<Vec<_>>>()?
        } else {
            let per = (nch + workers - 1) / workers;
            std::thread::scope(|scope| {
                let mut handles = Vec::new();
                let mut start = 0usize;
                while start < nch {
                    let end = (start + per).min(nch);
                    handles.push(scope.spawn(move || {
                        (start..end).map(|c| prepare_block(chunk, c)).collect::<io::Result<Vec<_>>>()
                    }));
                    start = end;
                }
                let mut all = Vec::with_capacity(nch);
                for h in handles {
                    match h.join() {
                        Ok(Ok(mut part)) => all.append(&mut part),
                        Ok(Err(e)) => return Err(e),
                        Err(_) => return Err(io::Error::new(io::ErrorKind::Other, "thread de compressão falhou")),
                    }
                }
                Ok(all)
            })?
        }
    };

    let mut block_stats = Vec::with_capacity(nch);
    let mut bytes_raw = 0usize;
    let mut bytes_compressed = 0usize;
    let mut file = open_options_create(&path)?;
    file.write_all(SEGMENT_MAGIC)?;
    file.write_all(&(header_json.len() as u32).to_le_bytes())?;
    file.write_all(&header_json)?;

    for (c, prep) in prepared.iter().enumerate() {
        let stats = &prep.stats;
        bytes_raw += prep.raw_len;
        bytes_compressed += prep.compressed.len();

        let mut bh = Vec::with_capacity(BLOCK_HEADER_LEN);
        bh.extend_from_slice(&(c as u16).to_le_bytes());
        bh.extend_from_slice(&(chunk.channel(c).len() as u32).to_le_bytes());
        bh.extend_from_slice(&(prep.raw_len as u32).to_le_bytes());
        bh.extend_from_slice(&(prep.compressed.len() as u32).to_le_bytes());
        bh.extend_from_slice(&prep.crc.to_le_bytes());
        bh.extend_from_slice(&(stats.rms as f32).to_le_bytes());
        bh.extend_from_slice(&stats.peak_to_peak.to_le_bytes());
        bh.extend_from_slice(&(stats.clipping_ratio as f32).to_le_bytes());
        bh.push(if stats.flatline { 1 } else { 0 });
        bh.extend_from_slice(&(stats.line_noise_50_hz as f32).to_le_bytes());
        bh.extend_from_slice(&(stats.line_noise_60_hz as f32).to_le_bytes());
        for &bp in &stats.bandpower {
            bh.extend_from_slice(&(bp as f32).to_le_bytes());
        }
        debug_assert_eq!(bh.len(), BLOCK_HEADER_LEN);
        file.write_all(&bh)?;
        file.write_all(&prep.compressed)?;
        block_stats.push(stats.clone());
    }
    file.sync_all()?;
    // durabilidade do nome no diretório (senão um crash pode perder o arquivo
    // mesmo com o conteúdo fsyncado)
    if let Some(parent) = path.parent() {
        if let Ok(dir) = File::open(parent) {
            let _ = dir.sync_all();
        }
    }
    Ok(SegmentInfo { path, header, block_stats, bytes_raw, bytes_compressed })
}

fn open_options_create(path: &Path) -> io::Result<File> {
    std::fs::OpenOptions::new().write(true).create_new(true).open(path)
}

fn unix_now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

#[derive(Debug, Clone)]
pub struct BlockMeta {
    pub channel_idx: usize,
    pub n_samples: usize,
    pub raw_len: usize,
    pub comp_len: usize,
    pub crc32: u32,
    pub stats: ChannelStats,
    /// Offset do payload comprimido no arquivo.
    pub data_offset: u64,
}

/// Leitor de segmento com índice de blocos residente (só zone maps) —
/// é o que permite pruning sem tocar nos payloads.
pub struct SegmentReader {
    pub header: SegmentHeader,
    pub blocks: Vec<BlockMeta>,
    #[allow(dead_code)] // usado apenas no fallback não-Unix
    path: PathBuf,
    /// Handle mantido aberto: leitura de bloco via `pread` (sem open/seek).
    file: File,
}

/// Resultado de leitura de um canal possivelmente podado.
#[derive(Debug)]
pub enum ChannelRead {
    Data(Vec<i16>),
    /// Bloco pulado pelo predicado de qualidade (zone map).
    Pruned(ChannelStats),
}

impl SegmentReader {
    pub fn open(path: impl AsRef<Path>) -> io::Result<Self> {
        let path = path.as_ref().to_path_buf();
        let mut file = File::open(&path)?;
        let mut magic = [0u8; 4];
        file.read_exact(&mut magic)?;
        if &magic != SEGMENT_MAGIC {
            return Err(io_invalid("magic NSG1 ausente"));
        }
        let mut lenb = [0u8; 4];
        file.read_exact(&mut lenb)?;
        let hlen = u32::from_le_bytes(lenb) as usize;
        let mut hb = vec![0u8; hlen];
        file.read_exact(&mut hb)?;
        let header: SegmentHeader =
            serde_json::from_slice(&hb).map_err(|e| io_invalid(format!("header: {e}")))?;
        if header.version != SEGMENT_VERSION {
            return Err(io_invalid(format!("versão de segmento não suportada: {}", header.version)));
        }
        let file_len = file.metadata()?.len();
        let mut blocks = Vec::with_capacity(header.n_channels);
        let mut pos = file.stream_position()?;
        while pos < file_len {
            file.seek(SeekFrom::Start(pos))?;
            let mut bh = vec![0u8; BLOCK_HEADER_LEN];
            file.read_exact(&mut bh)?;
            let channel_idx = u16::from_le_bytes(bh[0..2].try_into().unwrap()) as usize;
            let n_samples = u32::from_le_bytes(bh[2..6].try_into().unwrap()) as usize;
            let raw_len = u32::from_le_bytes(bh[6..10].try_into().unwrap()) as usize;
            let comp_len = u32::from_le_bytes(bh[10..14].try_into().unwrap()) as usize;
            let crc = u32::from_le_bytes(bh[14..18].try_into().unwrap());
            let f32_at = |off: usize| f32::from_le_bytes(bh[off..off + 4].try_into().unwrap()) as f64;
            let mut bandpower = [0.0; 5];
            for i in 0..5 {
                bandpower[i] = f32_at(39 + i * 4);
            }
            let stats = ChannelStats {
                rms: f32_at(18),
                peak_to_peak: i32::from_le_bytes(bh[22..26].try_into().unwrap()),
                clipping_ratio: f32_at(26),
                flatline: bh[30] != 0,
                line_noise_50_hz: f32_at(31),
                line_noise_60_hz: f32_at(35),
                bandpower,
            };
            let data_offset = pos + BLOCK_HEADER_LEN as u64;
            blocks.push(BlockMeta {
                channel_idx,
                n_samples,
                raw_len,
                comp_len,
                crc32: crc,
                stats,
                data_offset,
            });
            pos = data_offset + comp_len as u64;
        }
        blocks.sort_by_key(|b| b.channel_idx);
        Ok(Self { header, blocks, path, file })
    }

    fn read_block_raw(&self, block: &BlockMeta) -> io::Result<Vec<i16>> {
        let mut comp = vec![0u8; block.comp_len];
        #[cfg(unix)]
        {
            use std::os::unix::fs::FileExt;
            self.file.read_exact_at(&mut comp, block.data_offset)?;
        }
        #[cfg(not(unix))]
        {
            let mut file = File::open(&self.path)?;
            file.seek(SeekFrom::Start(block.data_offset))?;
            file.read_exact(&mut comp)?;
        }
        let raw = zstd::decode_all(comp.as_slice())
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;
        if raw.len() != block.raw_len || crc32(&raw) != block.crc32 {
            return Err(io_invalid(format!(
                "CRC/tamanho do bloco do canal {} divergem (corrupção em disco?)",
                block.channel_idx
            )));
        }
        let deltas = le_bytes_to_i16s(&raw);
        Ok(delta_decode(&deltas))
    }

    /// Lê um canal aplicando predicado de pruning sobre o zone map.
    /// `keep(&stats) == false` ⇒ bloco é pulado sem descompressão.
    pub fn read_channel_where<F: Fn(&ChannelStats) -> bool>(
        &self,
        channel: usize,
        keep: F,
    ) -> io::Result<ChannelRead> {
        let block = self
            .blocks
            .iter()
            .find(|b| b.channel_idx == channel)
            .ok_or_else(|| io_invalid(format!("canal {channel} ausente do segmento")))?;
        if !keep(&block.stats) {
            return Ok(ChannelRead::Pruned(block.stats));
        }
        Ok(ChannelRead::Data(self.read_block_raw(block)?))
    }

    pub fn read_channel(&self, channel: usize) -> io::Result<Vec<i16>> {
        match self.read_channel_where(channel, |_| true)? {
            ChannelRead::Data(v) => Ok(v),
            ChannelRead::Pruned(_) => Err(io_invalid("canal podado inesperadamente")),
        }
    }

    /// Lê o chunk inteiro aplicando pruning por bloco. Canais podados são
    /// omitidos de `channel_names`/`data` (o chamador decide a política).
    pub fn read_chunk_where<F: Fn(&ChannelStats) -> bool + Copy>(
        &self,
        keep: F,
    ) -> io::Result<(SignalChunk, usize, usize)> {
        let mut names = Vec::new();
        let mut missing: Vec<String> = self.header.missing_channels.clone();
        let mut data = Vec::new();
        let (mut read, mut pruned) = (0usize, 0usize);
        for block in &self.blocks {
            match self.read_channel_where(block.channel_idx, keep)? {
                ChannelRead::Data(v) => {
                    names.push(self.header.channel_names[block.channel_idx].clone());
                    data.extend_from_slice(&v);
                    read += 1;
                }
                ChannelRead::Pruned(_) => {
                    pruned += 1;
                    missing.push(self.header.channel_names[block.channel_idx].clone());
                }
            }
        }
        let chunk = SignalChunk {
            session_id: self.header.session_id.clone(),
            channel_names: names,
            missing_channels: missing,
            shard_index: self.header.shard_index,
            shard_count: self.header.shard_count,
            sample_rate_hz: self.header.sample_rate_hz,
            start_device_ts_ns: self.header.start_device_ts_ns,
            start_ingest_ts_ns: self.header.start_ingest_ts_ns,
            end_device_ts_ns: self.header.end_device_ts_ns,
            data,
        };
        Ok((chunk, read, pruned))
    }

    pub fn read_chunk(&self) -> io::Result<SignalChunk> {
        Ok(self.read_chunk_where(|_| true)?.0)
    }

    /// Verifica todos os blocos (descomprime + CRC). Retorna nº de blocos OK.
    pub fn verify(&self) -> io::Result<usize> {
        for block in &self.blocks {
            self.read_block_raw(block)?;
        }
        Ok(self.blocks.len())
    }
}

/// Atalhos funcionais.
pub fn read_segment(path: impl AsRef<Path>) -> io::Result<SignalChunk> {
    SegmentReader::open(path)?.read_chunk()
}

pub fn verify_segment(path: impl AsRef<Path>) -> io::Result<usize> {
    SegmentReader::open(path)?.verify()
}

#[cfg(test)]
mod tests {
    use super::*;
    use neuralsgbd_core::ClockSync;

    fn test_chunk() -> SignalChunk {
        let mut data = Vec::new();
        for c in 0..4 {
            data.extend(neuralsgbd_dsp::synthetic_channel(500, 250.0, c, 8000.0, 7));
        }
        // canal 3 flatline de propósito
        for v in &mut data[1500..2000] {
            *v = 3;
        }
        SignalChunk {
            session_id: "sess-test".into(),
            channel_names: vec!["Fp1".into(), "Fp2".into(), "Cz".into(), "EOG1".into()],
            missing_channels: Vec::new(),
            shard_index: 0,
            shard_count: 1,
            sample_rate_hz: 250.0,
            start_device_ts_ns: 1_000_000,
            start_ingest_ts_ns: 1_005_000,
            end_device_ts_ns: 1_000_000 + 2_000_000_000,
            data,
        }
    }

    fn tmp_path(name: &str) -> PathBuf {
        let p = std::env::temp_dir().join(format!("nsdb_seg_{}_{}.nsg", std::process::id(), name));
        let _ = std::fs::remove_file(&p);
        p
    }

    #[test]
    fn delta_roundtrip_extremos() {
        let v = vec![i16::MIN, i16::MAX, 0, -1, 32767, -32768];
        assert_eq!(delta_decode(&delta_encode(&v)), v);
    }

    #[test]
    fn delta_fronteiras_avx2() {
        // Fronteiras do bloco vetorizado (16×i16): regressão OOB histórica.
        for n in [0usize, 1, 15, 16, 17, 31, 32, 33, 47, 48, 49, 255, 256, 257, 1000] {
            let v: Vec<i16> = (0..n).map(|i| ((i as i32 * 37) % 2000 - 1000) as i16).collect();
            assert_eq!(delta_decode(&delta_encode(&v)), v, "n={n}");
        }
    }

    #[test]
    fn roundtrip_segmento_e_pruning() {
        let path = tmp_path("rt");
        let chunk = test_chunk();
        let info = write_segment(&path, 0, &chunk, ClockSync::new(0, 5000)).unwrap();
        assert!(info.compression_ratio() > 1.0, "razão={}", info.compression_ratio());

        let reader = SegmentReader::open(&path).unwrap();
        assert_eq!(reader.header.channel_names, chunk.channel_names);
        assert!(reader.blocks[3].stats.flatline, "canal 3 deveria ser flatline");

        // sem perda: chunk lido == chunk escrito
        let back = reader.read_chunk().unwrap();
        assert_eq!(back.data, chunk.data);
        assert_eq!(back.channel_names, chunk.channel_names);

        // pruning por zone map: flatline pulado sem descompressão
        let (kept, read, pruned) = reader.read_chunk_where(|s| !s.flatline).unwrap();
        assert_eq!((read, pruned), (3, 1));
        assert_eq!(kept.channel_names, vec!["Fp1", "Fp2", "Cz"]);
        assert_eq!(kept.missing_channels, vec!["EOG1"], "canal podado entra no bitmap de ausentes");

        assert_eq!(reader.verify().unwrap(), 4);
        // leituras concorrentes do mesmo segmento (imutável ⇒ sem bloqueio)
        {
            use std::sync::Arc;
            let reader = Arc::new(SegmentReader::open(&path).unwrap());
            let mut handles = Vec::new();
            for t in 0..4 {
                let r = reader.clone();
                handles.push(std::thread::spawn(move || {
                    for _ in 0..10 {
                        assert_eq!(r.read_channel(1).unwrap().len(), 500);
                    }
                    t
                }));
            }
            assert_eq!(handles.into_iter().map(|h| h.join().unwrap()).collect::<Vec<_>>(), vec![0, 1, 2, 3]);
        }
        // imutabilidade: segunda escrita no mesmo path falha
        assert!(write_segment(&path, 0, &chunk, ClockSync::new(0, 0)).is_err());
        let _ = std::fs::remove_file(&path);
    }
}
