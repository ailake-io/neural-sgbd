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
/// Footer opcional (compatível com leitores legados que param em EOF):
/// `[table_bytes | table_len u32 LE | "NIDX" (4B)]`, onde cada entrada tem
/// `BLOCK_HEADER_LEN + 8` bytes (`block_header` + `data_offset u64 LE`).
/// Permite abrir um segmento de 1024 canais com 1 único `pread`.
const FOOTER_MAGIC: &[u8; 4] = b"NIDX";
/// Tamanho fixo do cabeçalho de bloco em disco:
/// channel u16 | n_samples u32 | raw_len u32 | comp_len u32 | crc u32 |
/// rms f32 | p2p i32 | clipping f32 | flatline u8 | ln50 f32 | ln60 f32 | bp[5] f32
const BLOCK_HEADER_LEN: usize = 2 + 4 + 4 + 4 + 4 + 4 + 4 + 4 + 1 + 4 + 4 + 20;
const FOOTER_ENTRY_LEN: usize = BLOCK_HEADER_LEN + 8;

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
    #[cfg(target_arch = "aarch64")]
    {
        // SAFETY: NEON é obrigatório em aarch64.
        unsafe { delta_encode_neon(samples, &mut out) };
        return out;
    }
    #[cfg(not(target_arch = "aarch64"))]
    {
        let mut prev: i16 = 0;
        for (i, &x) in samples.iter().enumerate() {
            out[i] = x.wrapping_sub(prev);
            prev = x;
        }
        out
    }
}

/// Delta vetorizado em ARM NEON (8×i16 por instrução `vsubq_s16` — Apple Silicon / Jetson / RPi).
#[cfg(target_arch = "aarch64")]
#[target_feature(enable = "neon")]
unsafe fn delta_encode_neon(samples: &[i16], out: &mut [i16]) {
    use std::arch::aarch64::*;
    out[0] = samples[0];
    let n = samples.len();
    let mut i = 1usize;
    while i + 8 <= n {
        let cur = vld1q_s16(samples.as_ptr().add(i));
        let prev = vld1q_s16(samples.as_ptr().add(i - 1));
        vst1q_s16(out.as_mut_ptr().add(i), vsubq_s16(cur, prev));
        i += 8;
    }
    while i < n {
        out[i] = samples[i].wrapping_sub(samples[i - 1]);
        i += 1;
    }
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
    let mut out = vec![0i16; deltas.len()];
    if deltas.is_empty() {
        return out;
    }
    #[cfg(target_arch = "x86_64")]
    if std::is_x86_feature_detected!("avx2") {
        // SAFETY: detectado em runtime; loads/stores unaligned dentro dos slices.
        unsafe { delta_decode_avx2(deltas, &mut out) };
        return out;
    }
    let mut cur: i16 = 0;
    for (dst, &d) in out.iter_mut().zip(deltas.iter()) {
        cur = cur.wrapping_add(d);
        *dst = cur;
    }
    out
}

/// Prefix-sum vetorizado em AVX2 (16×i16 por iteração): soma por shifts dentro
/// de cada lane de 128 bits (8×i16) e propaga o carry acumulado entre lanes.
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
unsafe fn delta_decode_avx2(deltas: &[i16], out: &mut [i16]) {
    use std::arch::x86_64::*;
    let n = deltas.len();
    let mut i = 0usize;
    let mut carry: i16 = 0;
    while i + 16 <= n {
        let mut v = _mm256_loadu_si256(deltas.as_ptr().add(i) as *const __m256i);
        v = _mm256_add_epi16(v, _mm256_slli_si256::<2>(v));
        v = _mm256_add_epi16(v, _mm256_slli_si256::<4>(v));
        v = _mm256_add_epi16(v, _mm256_slli_si256::<8>(v));
        let lo_last = _mm256_extract_epi16::<7>(v) as i16;
        let c_lo = _mm256_set1_epi16(carry);
        let c_hi = _mm_set1_epi16(carry.wrapping_add(lo_last));
        let add = _mm256_inserti128_si256::<1>(c_lo, c_hi);
        let res = _mm256_add_epi16(v, add);
        _mm256_storeu_si256(out.as_mut_ptr().add(i) as *mut __m256i, res);
        carry = _mm256_extract_epi16::<15>(res) as i16;
        i += 16;
    }
    while i < n {
        carry = carry.wrapping_add(deltas[i]);
        out[i] = carry;
        i += 1;
    }
}

#[cfg(target_endian = "little")]
#[inline]
fn i16s_as_le_bytes(v: &[i16]) -> &[u8] {
    // SAFETY: i16 sem padding, alinhamento de u8 = 1, alvo little-endian.
    unsafe { std::slice::from_raw_parts(v.as_ptr() as *const u8, v.len() * 2) }
}

#[cfg(not(target_endian = "little"))]
fn i16s_to_le_bytes(v: &[i16]) -> Vec<u8> {
    let mut b = Vec::with_capacity(v.len() * 2);
    for &x in v {
        b.extend_from_slice(&x.to_le_bytes());
    }
    b
}

fn le_bytes_to_i16s(b: &[u8]) -> Vec<i16> {
    #[cfg(target_endian = "little")]
    {
        let n = b.len() / 2;
        let mut out = vec![0i16; n];
        // SAFETY: buffer contíguo de `n * 2` bytes em little-endian.
        let dst = unsafe { std::slice::from_raw_parts_mut(out.as_mut_ptr() as *mut u8, n * 2) };
        dst.copy_from_slice(&b[..n * 2]);
        out
    }
    #[cfg(not(target_endian = "little"))]
    {
        b.chunks_exact(2).map(|c| i16::from_le_bytes([c[0], c[1]])).collect()
    }
}

fn default_shard_count() -> u32 { 1 }
fn default_codec_name() -> String { "delta-zstd".into() }

/// Codecs lossless suportados por bloco no formato `.nsg` (`NSG1` retrocompatível).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum BlockCodec {
    /// 1ª ordem Delta (AVX2/NEON) + Zstd (padrão clássico).
    DeltaZstd,
    /// 2ª ordem Delta-of-Delta + Zstd (ótimo p/ EEG/LFP suave).
    DodZstd,
    /// Preditor linear adaptativo LPC ordem 2 (Levinson-Durbin Q12 exato) + Zstd.
    Lpc2Zstd,
    /// 1ª ordem Delta + LZ4 puro Rust (`lz4_flex`, ultra-rápido p/ hot-path).
    DeltaLz4,
    /// Escolhe automaticamente por canal o menor tamanho entre Delta/DoD/LPC2 + Zstd.
    Auto,
}

impl BlockCodec {
    pub fn as_str(self) -> &'static str {
        match self {
            BlockCodec::DeltaZstd => "delta-zstd",
            BlockCodec::DodZstd => "dod-zstd",
            BlockCodec::Lpc2Zstd => "lpc2-zstd",
            BlockCodec::DeltaLz4 => "delta-lz4",
            BlockCodec::Auto => "auto",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "delta-zstd" | "delta" | "zstd" => Some(BlockCodec::DeltaZstd),
            "dod-zstd" | "dod" | "delta-of-delta" => Some(BlockCodec::DodZstd),
            "lpc2-zstd" | "lpc2" | "lpc" => Some(BlockCodec::Lpc2Zstd),
            "delta-lz4" | "lz4" => Some(BlockCodec::DeltaLz4),
            "auto" => Some(BlockCodec::Auto),
            _ => None,
        }
    }
}

/// Delta-of-Delta (2ª ordem) exato com aritmética wrapping em `i16`.
pub fn dod_encode(samples: &[i16]) -> Vec<i16> {
    let n = samples.len();
    let mut out = vec![0i16; n];
    if n == 0 { return out; }
    out[0] = samples[0];
    if n == 1 { return out; }
    out[1] = samples[1].wrapping_sub(samples[0]);
    for i in 2..n {
        let pred = samples[i - 1].wrapping_mul(2).wrapping_sub(samples[i - 2]);
        out[i] = samples[i].wrapping_sub(pred);
    }
    out
}

pub fn dod_decode(residuals: &[i16]) -> Vec<i16> {
    let n = residuals.len();
    let mut out = vec![0i16; n];
    if n == 0 { return out; }
    out[0] = residuals[0];
    if n == 1 { return out; }
    out[1] = out[0].wrapping_add(residuals[1]);
    for i in 2..n {
        let pred = out[i - 1].wrapping_mul(2).wrapping_sub(out[i - 2]);
        out[i] = pred.wrapping_add(residuals[i]);
    }
    out
}

/// Preditor linear adaptativo LPC ordem 2 (Levinson-Durbin em ponto fixo Q12,
/// 100% lossless bit-exato): armazena `[q1, q2, residuais...]` como `Vec<i16>`.
pub fn lpc2_encode(samples: &[i16]) -> Vec<i16> {
    let n = samples.len();
    if n == 0 {
        return Vec::new();
    }
    // Estima autocorrelação (r0, r1, r2) sobre até 4096 amostras
    let lim = n.min(4096);
    let (mut r0, mut r1, mut r2) = (0.0f64, 0.0f64, 0.0f64);
    for i in 0..lim {
        let x = samples[i] as f64;
        r0 += x * x;
        if i >= 1 { r1 += x * (samples[i - 1] as f64); }
        if i >= 2 { r2 += x * (samples[i - 2] as f64); }
    }
    let (a1, a2) = if r0 > 1e-6 {
        let k1 = (r1 / r0).clamp(-0.99, 0.99);
        let e1 = r0 * (1.0 - k1 * k1);
        let k2 = if e1 > 1e-6 {
            ((r2 - k1 * r1) / e1).clamp(-0.99, 0.99)
        } else {
            0.0
        };
        ((k1 - k2 * k1).clamp(-1.99, 1.99), k2.clamp(-1.99, 1.99))
    } else {
        (1.0, 0.0)
    };
    let q1 = (a1 * 4096.0).round() as i16;
    let q2 = (a2 * 4096.0).round() as i16;

    let mut out = Vec::with_capacity(n + 2);
    out.push(q1);
    out.push(q2);
    out.push(samples[0]);
    if n >= 2 {
        out.push(samples[1].wrapping_sub(samples[0]));
    }
    for i in 2..n {
        let pred = (((q1 as i32) * (samples[i - 1] as i32)
            + (q2 as i32) * (samples[i - 2] as i32)) >> 12) as i16;
        out.push(samples[i].wrapping_sub(pred));
    }
    out
}

pub fn lpc2_decode(encoded: &[i16]) -> io::Result<Vec<i16>> {
    if encoded.is_empty() {
        return Ok(Vec::new());
    }
    if encoded.len() < 3 {
        return Err(io_invalid("bloco LPC2 truncado"));
    }
    let q1 = encoded[0] as i32;
    let q2 = encoded[1] as i32;
    let res = &encoded[2..];
    let n = res.len();
    let mut out = vec![0i16; n];
    out[0] = res[0];
    if n >= 2 {
        out[1] = out[0].wrapping_add(res[1]);
    }
    for i in 2..n {
        let pred = ((q1 * (out[i - 1] as i32) + q2 * (out[i - 2] as i32)) >> 12) as i16;
        out[i] = pred.wrapping_add(res[i]);
    }
    Ok(out)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CodecBenchRow {
    pub codec: String,
    pub raw_bytes: usize,
    pub compressed_bytes: usize,
    pub ratio: f64,
    pub encode_us: f64,
    pub decode_us: f64,
    pub encode_mb_s: f64,
    pub decode_mb_s: f64,
}

/// Benchmark reproduzível comparando Delta+Zstd, DoD+Zstd, LPC2+Zstd e Delta+LZ4
/// sobre um mesmo vetor de amostras (garantindo roundtrip bit-exato).
pub fn bench_codecs(samples: &[i16]) -> io::Result<Vec<CodecBenchRow>> {
    let raw_bytes = samples.len() * 2;
    let mut out = Vec::new();
    let mut comp = WorkerCompressor::new();
    for codec in [
        BlockCodec::DeltaZstd,
        BlockCodec::DodZstd,
        BlockCodec::Lpc2Zstd,
        BlockCodec::DeltaLz4,
    ] {
        let t0 = std::time::Instant::now();
        let (encoded_bytes, crc, raw_len) = encode_samples_with_codec(samples, codec, &mut comp)?;
        let enc_s = t0.elapsed().as_secs_f64().max(1e-9);

        let t1 = std::time::Instant::now();
        let decoded = decode_samples_with_codec(&encoded_bytes, raw_len, crc, codec)?;
        let dec_s = t1.elapsed().as_secs_f64().max(1e-9);
        if decoded != samples {
            return Err(io_invalid(format!("codec {} falhou no roundtrip lossless!", codec.as_str())));
        }
        let comp_bytes = encoded_bytes.len();
        let mb = raw_bytes as f64 / 1e6;
        out.push(CodecBenchRow {
            codec: codec.as_str().into(),
            raw_bytes,
            compressed_bytes: comp_bytes,
            ratio: raw_bytes as f64 / comp_bytes.max(1) as f64,
            encode_us: enc_s * 1e6,
            decode_us: dec_s * 1e6,
            encode_mb_s: mb / enc_s,
            decode_mb_s: mb / dec_s,
        });
    }
    Ok(out)
}

fn encode_samples_with_codec(
    samples: &[i16],
    codec: BlockCodec,
    comp: &mut WorkerCompressor,
) -> io::Result<(Vec<u8>, u32, usize)> {
    let transformed = match codec {
        BlockCodec::DeltaZstd | BlockCodec::DeltaLz4 | BlockCodec::Auto => delta_encode(samples),
        BlockCodec::DodZstd => dod_encode(samples),
        BlockCodec::Lpc2Zstd => lpc2_encode(samples),
    };
    #[cfg(target_endian = "little")]
    let raw: &[u8] = i16s_as_le_bytes(&transformed);
    #[cfg(not(target_endian = "little"))]
    let raw_owned = i16s_to_le_bytes(&transformed);
    #[cfg(not(target_endian = "little"))]
    let raw: &[u8] = raw_owned.as_slice();

    let crc = crc32(raw);
    let raw_len = raw.len();
    let compressed = match codec {
        BlockCodec::DeltaLz4 => lz4_flex::block::compress(raw),
        _ => comp.compress(raw)?,
    };
    Ok((compressed, crc, raw_len))
}

fn decode_samples_with_codec(
    comp: &[u8],
    raw_len: usize,
    expected_crc: u32,
    codec: BlockCodec,
) -> io::Result<Vec<i16>> {
    let raw = match codec {
        BlockCodec::DeltaLz4 => lz4_flex::block::decompress(comp, raw_len)
            .map_err(|e| io_invalid(format!("lz4: {e}")))?,
        _ => {
            thread_local! {
                static ZSTD_DEC: std::cell::RefCell<Option<zstd::bulk::Decompressor<'static>>> =
                    const { std::cell::RefCell::new(None) };
            }
            ZSTD_DEC.with(|cell| -> io::Result<Vec<u8>> {
                let mut opt = cell.borrow_mut();
                if opt.is_none() {
                    *opt = Some(
                        zstd::bulk::Decompressor::new()
                            .map_err(|e| io::Error::new(io::ErrorKind::Other, e.to_string()))?,
                    );
                }
                opt.as_mut()
                    .unwrap()
                    .decompress(comp, raw_len)
                    .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))
            })?
        }
    };
    if raw.len() != raw_len || crc32(&raw) != expected_crc {
        return Err(io_invalid("CRC/tamanho do bloco divergem (corrupção em disco?)"));
    }
    let vals = le_bytes_to_i16s(&raw);
    match codec {
        BlockCodec::DeltaZstd | BlockCodec::DeltaLz4 | BlockCodec::Auto => Ok(delta_decode(&vals)),
        BlockCodec::DodZstd => Ok(dod_decode(&vals)),
        BlockCodec::Lpc2Zstd => lpc2_decode(&vals),
    }
}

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
    /// Escala física por canal (µV/unidade i16; vazio = 1.0).
    #[serde(default)]
    pub channel_scales: Vec<f32>,
    /// Offset físico por canal (µV em i16 == 0; vazio = 0.0).
    #[serde(default)]
    pub channel_offsets: Vec<f32>,
    #[serde(default)]
    pub shard_index: u32,
    #[serde(default = "default_shard_count")]
    pub shard_count: u32,
    /// Codec padrão do segmento (`delta-zstd`, `dod-zstd`, `lpc2-zstd`, `delta-lz4`, `auto`).
    #[serde(default = "default_codec_name")]
    pub codec: String,
    /// Codec efetivo escolhido por bloco (preenchido quando `codec == "auto"`).
    #[serde(default)]
    pub block_codecs: Vec<String>,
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
    chosen_codec: BlockCodec,
}

/// Compressor Zstd reutilizável por worker (evita alocar/destruir CCtx por canal).
struct WorkerCompressor {
    level1: Option<zstd::bulk::Compressor<'static>>,
    level3: Option<zstd::bulk::Compressor<'static>>,
}

impl WorkerCompressor {
    fn new() -> Self {
        Self { level1: None, level3: None }
    }

    fn compress(&mut self, raw: &[u8]) -> io::Result<Vec<u8>> {
        // nível adaptativo: bloco grande (alta taxa) → Zstd-1 (vazão);
        // bloco pequeno → Zstd-3 (razão). Sem perda em ambos os casos.
        let slot = if raw.len() >= 4 * 1024 * 1024 {
            if self.level1.is_none() {
                self.level1 = Some(
                    zstd::bulk::Compressor::new(1)
                        .map_err(|e| io::Error::new(io::ErrorKind::Other, e.to_string()))?,
                );
            }
            self.level1.as_mut().unwrap()
        } else {
            if self.level3.is_none() {
                self.level3 = Some(
                    zstd::bulk::Compressor::new(3)
                        .map_err(|e| io::Error::new(io::ErrorKind::Other, e.to_string()))?,
                );
            }
            self.level3.as_mut().unwrap()
        };
        slot.compress(raw)
            .map_err(|e| io::Error::new(io::ErrorKind::Other, e.to_string()))
    }
}

fn prepare_block(
    chunk: &SignalChunk,
    c: usize,
    codec: BlockCodec,
    comp: &mut WorkerCompressor,
) -> io::Result<Prepared> {
    let samples = chunk.channel(c);
    let stats = channel_stats(samples, chunk.sample_rate_hz);
    if codec == BlockCodec::Auto {
        let mut best: Option<(BlockCodec, Vec<u8>, u32, usize)> = None;
        for cand in [BlockCodec::DeltaZstd, BlockCodec::DodZstd, BlockCodec::Lpc2Zstd] {
            let (compressed, crc, raw_len) = encode_samples_with_codec(samples, cand, comp)?;
            let better = best.as_ref().map(|b| compressed.len() < b.1.len()).unwrap_or(true);
            if better {
                best = Some((cand, compressed, crc, raw_len));
            }
        }
        let (chosen_codec, compressed, crc, raw_len) = best.unwrap();
        return Ok(Prepared { stats, raw_len, crc, compressed, chosen_codec });
    }
    let (compressed, crc, raw_len) = encode_samples_with_codec(samples, codec, comp)?;
    Ok(Prepared { stats, raw_len, crc, compressed, chosen_codec: codec })
}

fn encode_block_header(
    channel_idx: usize,
    n_samples: usize,
    raw_len: usize,
    comp_len: usize,
    crc: u32,
    stats: &ChannelStats,
) -> [u8; BLOCK_HEADER_LEN] {
    let mut bh = [0u8; BLOCK_HEADER_LEN];
    bh[0..2].copy_from_slice(&(channel_idx as u16).to_le_bytes());
    bh[2..6].copy_from_slice(&(n_samples as u32).to_le_bytes());
    bh[6..10].copy_from_slice(&(raw_len as u32).to_le_bytes());
    bh[10..14].copy_from_slice(&(comp_len as u32).to_le_bytes());
    bh[14..18].copy_from_slice(&crc.to_le_bytes());
    bh[18..22].copy_from_slice(&(stats.rms as f32).to_le_bytes());
    bh[22..26].copy_from_slice(&stats.peak_to_peak.to_le_bytes());
    bh[26..30].copy_from_slice(&(stats.clipping_ratio as f32).to_le_bytes());
    bh[30] = if stats.flatline { 1 } else { 0 };
    bh[31..35].copy_from_slice(&(stats.line_noise_50_hz as f32).to_le_bytes());
    bh[35..39].copy_from_slice(&(stats.line_noise_60_hz as f32).to_le_bytes());
    for (i, &bp) in stats.bandpower.iter().enumerate() {
        let off = 39 + i * 4;
        bh[off..off + 4].copy_from_slice(&(bp as f32).to_le_bytes());
    }
    bh
}

fn decode_block_header(bh: &[u8], data_offset: u64) -> BlockMeta {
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
    BlockMeta { channel_idx, n_samples, raw_len, comp_len, crc32: crc, stats, data_offset }
}

/// Escreve um `SignalChunk` como segmento imutável usando o codec padrão (`DeltaZstd`).
pub fn write_segment(
    path: impl AsRef<Path>,
    seq: u64,
    chunk: &SignalChunk,
    clock: ClockSync,
) -> io::Result<SegmentInfo> {
    write_segment_with_codec(path, seq, chunk, clock, BlockCodec::DeltaZstd)
}

/// Escreve um `SignalChunk` como segmento imutável com seleção explícita de codec
/// (`DeltaZstd`, `DodZstd`, `Lpc2Zstd`, `DeltaLz4` ou `Auto` por canal).
pub fn write_segment_with_codec(
    path: impl AsRef<Path>,
    seq: u64,
    chunk: &SignalChunk,
    clock: ClockSync,
    codec: BlockCodec,
) -> io::Result<SegmentInfo> {
    let path = path.as_ref().to_path_buf();
    if path.exists() {
        return Err(io_invalid(format!("segmento já existe (imutável): {}", path.display())));
    }
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }

    // Prepara os blocos em paralelo (stats + preditor + Zstd/LZ4 são CPU-bound e
    // independentes por canal); cada worker reutiliza seu próprio CCtx Zstd.
    let nch = chunk.n_channels();
    let prepared: Vec<Prepared> = {
        let workers = std::thread::available_parallelism().map(|n| n.get()).unwrap_or(1).min(nch.max(1));
        if workers <= 1 || nch < 8 {
            let mut comp = WorkerCompressor::new();
            (0..nch).map(|c| prepare_block(chunk, c, codec, &mut comp)).collect::<io::Result<Vec<_>>>()?
        } else {
            let per = (nch + workers - 1) / workers;
            std::thread::scope(|scope| {
                let mut handles = Vec::new();
                let mut start = 0usize;
                while start < nch {
                    let end = (start + per).min(nch);
                    handles.push(scope.spawn(move || {
                        let mut comp = WorkerCompressor::new();
                        (start..end).map(|c| prepare_block(chunk, c, codec, &mut comp)).collect::<io::Result<Vec<_>>>()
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

    let block_codecs: Vec<String> = if codec == BlockCodec::Auto {
        prepared.iter().map(|p| p.chosen_codec.as_str().to_string()).collect()
    } else {
        Vec::new()
    };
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
        channel_scales: chunk.channel_scales.clone(),
        channel_offsets: chunk.channel_offsets.clone(),
        shard_index: chunk.shard_index,
        shard_count: chunk.shard_count.max(1),
        codec: codec.as_str().into(),
        block_codecs,
        sample_rate_hz: chunk.sample_rate_hz,
        n_samples_per_channel: chunk.n_samples_per_channel(),
        clock,
        created_at_unix: unix_now(),
    };
    let header_json = serde_json::to_vec(&header)
        .map_err(|e| io_invalid(format!("header: {e}")))?;

    let mut block_stats = Vec::with_capacity(nch);
    let mut bytes_raw = 0usize;
    let mut bytes_compressed = 0usize;
    let mut file = open_options_create(&path)?;
    file.write_all(SEGMENT_MAGIC)?;
    file.write_all(&(header_json.len() as u32).to_le_bytes())?;
    file.write_all(&header_json)?;

    let mut cur_offset = (4 + 4 + header_json.len()) as u64;
    let mut footer_table = Vec::with_capacity(nch * FOOTER_ENTRY_LEN);
    for (c, prep) in prepared.iter().enumerate() {
        let stats = &prep.stats;
        bytes_raw += prep.raw_len;
        bytes_compressed += prep.compressed.len();

        let bh = encode_block_header(
            c,
            chunk.channel(c).len(),
            prep.raw_len,
            prep.compressed.len(),
            prep.crc,
            stats,
        );
        let data_offset = cur_offset + BLOCK_HEADER_LEN as u64;
        file.write_all(&bh)?;
        file.write_all(&prep.compressed)?;
        cur_offset = data_offset + prep.compressed.len() as u64;

        footer_table.extend_from_slice(&bh);
        footer_table.extend_from_slice(&data_offset.to_le_bytes());
        block_stats.push(*stats);
    }
    // Footer contíguo de zone maps/offsets: abre 1024 canais em 1 único pread.
    file.write_all(&footer_table)?;
    file.write_all(&(footer_table.len() as u32).to_le_bytes())?;
    file.write_all(FOOTER_MAGIC)?;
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
        let file_len = file.metadata()?.len();
        let mut magic = [0u8; 4];
        file.read_exact(&mut magic)?;
        if &magic != SEGMENT_MAGIC {
            return Err(io_invalid("magic NSG1 ausente"));
        }
        let mut lenb = [0u8; 4];
        file.read_exact(&mut lenb)?;
        let hlen = u32::from_le_bytes(lenb) as usize;
        if hlen as u64 > file_len.saturating_sub(8) || hlen > 32 * 1024 * 1024 {
            return Err(io_invalid(format!("tamanho de header NSG1 inválido: {hlen}")));
        }
        let mut hb = vec![0u8; hlen];
        file.read_exact(&mut hb)?;
        let header: SegmentHeader =
            serde_json::from_slice(&hb).map_err(|e| io_invalid(format!("header: {e}")))?;
        if header.version != SEGMENT_VERSION {
            return Err(io_invalid(format!("versão de segmento não suportada: {}", header.version)));
        }
        let header_end = file.stream_position()?;
        // Fast path: tenta ler o footer contíguo `NIDX` em 1 leitura (0 seeks por canal).
        let mut blocks = if let Some(indexed) = Self::try_read_footer_index(&mut file, header_end, file_len)? {
            indexed
        } else {
            // Fallback compatível com segmentos v1 gravados antes do footer.
            let mut blocks = Vec::with_capacity(header.n_channels.min(4096));
            let mut pos = header_end;
            let mut bh = [0u8; BLOCK_HEADER_LEN];
            while pos < file_len {
                file.seek(SeekFrom::Start(pos))?;
                file.read_exact(&mut bh)?;
                let data_offset = pos + BLOCK_HEADER_LEN as u64;
                let meta = decode_block_header(&bh, data_offset);
                let next_pos = data_offset
                    .checked_add(meta.comp_len as u64)
                    .ok_or_else(|| io_invalid("overflow de offset de bloco NSG1"))?;
                if next_pos > file_len {
                    return Err(io_invalid("bloco NSG1 truncado além do EOF"));
                }
                pos = next_pos;
                blocks.push(meta);
            }
            blocks
        };
        blocks.sort_by_key(|b| b.channel_idx);
        Ok(Self { header, blocks, path, file })
    }

    fn try_read_footer_index(
        file: &mut File,
        header_end: u64,
        file_len: u64,
    ) -> io::Result<Option<Vec<BlockMeta>>> {
        if file_len < header_end + 8 {
            return Ok(None);
        }
        let mut tail = [0u8; 8];
        file.seek(SeekFrom::Start(file_len - 8))?;
        file.read_exact(&mut tail)?;
        if &tail[4..8] != FOOTER_MAGIC {
            return Ok(None);
        }
        let table_len = u32::from_le_bytes(tail[0..4].try_into().unwrap()) as usize;
        if table_len % FOOTER_ENTRY_LEN != 0 {
            return Ok(None);
        }
        let table_start = match (file_len - 8).checked_sub(table_len as u64) {
            Some(s) if s >= header_end => s,
            _ => return Ok(None),
        };
        let mut buf = vec![0u8; table_len];
        file.seek(SeekFrom::Start(table_start))?;
        file.read_exact(&mut buf)?;
        let n = table_len / FOOTER_ENTRY_LEN;
        let mut blocks = Vec::with_capacity(n);
        for entry in buf.chunks_exact(FOOTER_ENTRY_LEN) {
            let data_offset = u64::from_le_bytes(entry[BLOCK_HEADER_LEN..FOOTER_ENTRY_LEN].try_into().unwrap());
            blocks.push(decode_block_header(&entry[..BLOCK_HEADER_LEN], data_offset));
        }
        Ok(Some(blocks))
    }

    fn codec_for_channel(&self, channel_idx: usize) -> BlockCodec {
        if let Some(name) = self.header.block_codecs.get(channel_idx) {
            if let Some(c) = BlockCodec::parse(name) {
                return c;
            }
        }
        BlockCodec::parse(&self.header.codec).unwrap_or(BlockCodec::DeltaZstd)
    }

    fn read_block_raw(&self, block: &BlockMeta) -> io::Result<Vec<i16>> {
        if block.raw_len == 0 {
            return Ok(Vec::new());
        }
        let file_len = self.file.metadata()?.len();
        if block.data_offset.saturating_add(block.comp_len as u64) > file_len
            || block.raw_len > 512 * 1024 * 1024
        {
            return Err(io_invalid(format!(
                "tamanho/offset de bloco inválido no canal {} (comp={}, raw={})",
                block.channel_idx, block.comp_len, block.raw_len
            )));
        }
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
        let codec = self.codec_for_channel(block.channel_idx);
        decode_samples_with_codec(&comp, block.raw_len, block.crc32, codec).map_err(|e| {
            io_invalid(format!(
                "bloco do canal {} ({}): {e}",
                block.channel_idx,
                codec.as_str()
            ))
        })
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
    /// Descompressão + CRC + delta_decode rodam em paralelo sobre `pread`.
    pub fn read_chunk_where<F: Fn(&ChannelStats) -> bool + Copy>(
        &self,
        keep: F,
    ) -> io::Result<(SignalChunk, usize, usize)> {
        let mut names = Vec::new();
        let mut scales = Vec::new();
        let mut offsets = Vec::new();
        let has_scales = !self.header.channel_scales.is_empty();
        let has_offsets = !self.header.channel_offsets.is_empty();
        let mut missing: Vec<String> = self.header.missing_channels.clone();
        let mut kept_blocks: Vec<&BlockMeta> = Vec::with_capacity(self.blocks.len());
        let mut pruned = 0usize;
        for block in &self.blocks {
            if keep(&block.stats) {
                names.push(self.header.channel_names[block.channel_idx].clone());
                if has_scales {
                    scales.push(self.header.channel_scales.get(block.channel_idx).copied().unwrap_or(1.0));
                }
                if has_offsets {
                    offsets.push(self.header.channel_offsets.get(block.channel_idx).copied().unwrap_or(0.0));
                }
                kept_blocks.push(block);
            } else {
                pruned += 1;
                missing.push(self.header.channel_names[block.channel_idx].clone());
            }
        }
        let read = kept_blocks.len();
        let total_samples: usize = kept_blocks.iter().map(|b| b.n_samples).sum();
        let mut data = Vec::with_capacity(total_samples);

        let workers = std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(1)
            .min(read.max(1));
        if workers <= 1 || read < 8 {
            for block in &kept_blocks {
                data.extend_from_slice(&self.read_block_raw(block)?);
            }
        } else {
            let per = (read + workers - 1) / workers;
            let parts: Vec<Vec<Vec<i16>>> = std::thread::scope(|scope| {
                let mut handles = Vec::new();
                let mut start = 0usize;
                while start < read {
                    let end = (start + per).min(read);
                    let slice = &kept_blocks[start..end];
                    handles.push(scope.spawn(move || {
                        slice
                            .iter()
                            .map(|b| self.read_block_raw(b))
                            .collect::<io::Result<Vec<_>>>()
                    }));
                    start = end;
                }
                let mut out = Vec::with_capacity(handles.len());
                for h in handles {
                    match h.join() {
                        Ok(Ok(part)) => out.push(part),
                        Ok(Err(e)) => return Err(e),
                        Err(_) => return Err(io::Error::new(io::ErrorKind::Other, "thread de leitura falhou")),
                    }
                }
                Ok(out)
            })?;
            for part in parts {
                for ch in part {
                    data.extend_from_slice(&ch);
                }
            }
        }
        let chunk = SignalChunk {
            session_id: self.header.session_id.clone(),
            channel_names: names,
            missing_channels: missing,
            channel_scales: scales,
            channel_offsets: offsets,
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

    /// Verifica todos os blocos em paralelo (descomprime + CRC). Retorna nº de blocos OK.
    pub fn verify(&self) -> io::Result<usize> {
        let n = self.blocks.len();
        let workers = std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(1)
            .min(n.max(1));
        if workers <= 1 || n < 8 {
            for block in &self.blocks {
                self.read_block_raw(block)?;
            }
            return Ok(n);
        }
        let per = (n + workers - 1) / workers;
        std::thread::scope(|scope| {
            let mut handles = Vec::new();
            let mut start = 0usize;
            while start < n {
                let end = (start + per).min(n);
                let slice = &self.blocks[start..end];
                handles.push(scope.spawn(move || -> io::Result<()> {
                    for b in slice {
                        self.read_block_raw(b)?;
                    }
                    Ok(())
                }));
                start = end;
            }
            for h in handles {
                match h.join() {
                    Ok(Ok(())) => {}
                    Ok(Err(e)) => return Err(e),
                    Err(_) => return Err(io::Error::new(io::ErrorKind::Other, "thread de verify falhou")),
                }
            }
            Ok(())
        })?;
        Ok(n)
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
            channel_scales: Vec::new(),
            channel_offsets: Vec::new(),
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
        // Fronteiras do bloco vetorizado (16×i16): regressão OOB e wrapping extremo.
        for n in [0usize, 1, 15, 16, 17, 31, 32, 33, 47, 48, 49, 255, 256, 257, 1000] {
            let v: Vec<i16> = (0..n)
                .map(|i| match i % 17 {
                    0 => i16::MAX,
                    1 => i16::MIN,
                    _ => ((i as i32 * 373) % 40000 - 20000) as i16,
                })
                .collect();
            assert_eq!(delta_decode(&delta_encode(&v)), v, "n={n}");
        }
    }

    #[test]
    fn fallback_legado_sem_footer_nidx() {
        let path = tmp_path("legacy_nofooter");
        let chunk = test_chunk();
        write_segment(&path, 0, &chunk, ClockSync::new(0, 5000)).unwrap();
        // Remove o footer NIDX (simula segmento v1 legado sem índice no fim)
        let mut bytes = std::fs::read(&path).unwrap();
        let n = bytes.len();
        assert_eq!(&bytes[n - 4..], FOOTER_MAGIC);
        let tlen = u32::from_le_bytes(bytes[n - 8..n - 4].try_into().unwrap()) as usize;
        bytes.truncate(n - 8 - tlen);
        std::fs::write(&path, &bytes).unwrap();
        let reader = SegmentReader::open(&path).unwrap();
        assert_eq!(reader.blocks.len(), 4);
        assert_eq!(reader.read_chunk().unwrap().data, chunk.data);
        let _ = std::fs::remove_file(&path);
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

    #[test]
    fn header_legado_sem_shard_usa_defaults_corretos() {
        let legacy = r#"{
            "version": 1, "session_id": "s0", "seq": 0,
            "start_device_ts_ns": 0, "end_device_ts_ns": 1000,
            "start_ingest_ts_ns": 0, "n_channels": 1,
            "channel_names": ["Cz"], "sample_rate_hz": 250.0,
            "n_samples_per_channel": 10,
            "clock": {"anchor_device_ns": 0, "anchor_ingest_ns": 0, "drift_ppm": 0.0},
            "created_at_unix": 0
        }"#;
        let h: SegmentHeader = serde_json::from_str(legacy).unwrap();
        assert_eq!(h.shard_index, 0);
        assert_eq!(h.shard_count, 1);
        assert_eq!(h.codec, "delta-zstd");
    }

    #[test]
    fn codecs_lossless_dod_lpc2_lz4_auto_e_bench() {
        // Sinal neural suave + extremos i16 para provar 100% lossless bit-exato
        let mut samples: Vec<i16> = (0..4000)
            .map(|i| {
                let t = i as f64 / 250.0;
                ((t * 10.0 * std::f64::consts::TAU).sin() * 4000.0
                    + (t * 22.0 * std::f64::consts::TAU).cos() * 1200.0) as i16
            })
            .collect();
        samples[10] = i16::MIN;
        samples[11] = i16::MAX;
        samples[12] = i16::MIN;

        assert_eq!(dod_decode(&dod_encode(&samples)), samples);
        assert_eq!(lpc2_decode(&lpc2_encode(&samples)).unwrap(), samples);

        let bench = bench_codecs(&samples).unwrap();
        assert_eq!(bench.len(), 4);
        assert!(bench.iter().all(|b| b.ratio > 1.0));

        // Roundtrip de segmento .nsg em cada codec (incluindo Auto e DeltaLz4)
        let dir = std::env::temp_dir();
        for codec in [
            BlockCodec::DeltaZstd,
            BlockCodec::DodZstd,
            BlockCodec::Lpc2Zstd,
            BlockCodec::DeltaLz4,
            BlockCodec::Auto,
        ] {
            let p = dir.join(format!("nsdb_codec_{}_{}.nsg", codec.as_str(), std::process::id()));
            let _ = std::fs::remove_file(&p);
            let mut data = Vec::with_capacity(samples.len() * 2);
            data.extend_from_slice(&samples);
            data.extend_from_slice(&samples);
            let chunk = SignalChunk {
                session_id: "s-codec".into(),
                channel_names: vec!["C3".into(), "C4".into()],
                missing_channels: Vec::new(),
                channel_scales: Vec::new(),
                channel_offsets: Vec::new(),
                shard_index: 0,
                shard_count: 1,
                sample_rate_hz: 250.0,
                start_device_ts_ns: 0,
                end_device_ts_ns: 16_000_000_000,
                start_ingest_ts_ns: 0,
                data,
            };
            write_segment_with_codec(&p, 0, &chunk, ClockSync::new(0, 0), codec).unwrap();
            let reader = SegmentReader::open(&p).unwrap();
            assert_eq!(reader.header.codec, codec.as_str());
            assert_eq!(reader.read_channel(0).unwrap(), samples);
            assert_eq!(reader.read_channel(1).unwrap(), samples);
            assert_eq!(reader.verify().unwrap(), 2);
            let _ = std::fs::remove_file(&p);
        }
    }
}
