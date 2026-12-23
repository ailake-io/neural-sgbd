//! Tipos centrais do Neural-SGBD: frames, chunks de sinal, relógio duplo e estatísticas.
//!
//! Invariante #1 do projeto: o sinal bruto é imutável. Estes tipos são apenas
//! representações em memória; persistência vive em `neuralsgbd-storage`.

use serde::{Deserialize, Serialize};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum CoreError {
    #[error("dimensões inválidas: {0}")]
    InvalidDimensions(String),
    #[error("relógio inválido: {0}")]
    InvalidClock(String),
}

/// Um quadro de ingestão (hot path).
///
/// `data` é **channel-major**: `data[channel * n_samples + amostra]`.
/// Channel-major (SoA por canal) é o layout que serve tanto "todos os canais
/// de uma janela curta" quanto "1 canal por horas" sem transpose, e é o layout
/// dos blocos de segmento em disco.
#[derive(Debug, Clone, PartialEq)]
pub struct Frame {
    pub seq: u64,
    pub device_ts_ns: i64,
    pub ingest_ts_ns: i64,
    pub n_channels: u16,
    pub n_samples: u16,
    pub data: Vec<i16>,
}

impl Frame {
    pub fn new(
        seq: u64,
        device_ts_ns: i64,
        ingest_ts_ns: i64,
        n_channels: u16,
        n_samples: u16,
        data: Vec<i16>,
    ) -> Result<Self, CoreError> {
        let expected = n_channels as usize * n_samples as usize;
        if data.len() != expected {
            return Err(CoreError::InvalidDimensions(format!(
                "esperado {expected} amostras ({n_channels}ch × {n_samples}), recebido {}",
                data.len()
            )));
        }
        Ok(Self { seq, device_ts_ns, ingest_ts_ns, n_channels, n_samples, data })
    }

    pub fn channel(&self, channel: usize) -> &[i16] {
        let s = self.n_samples as usize;
        &self.data[channel * s..(channel + 1) * s]
    }

    pub fn raw_bytes(&self) -> usize {
        self.data.len() * 2
    }
}

/// Um bloco contínuo de sinal de uma sessão, pronto para flush em segmento.
#[derive(Debug, Clone, PartialEq)]
pub struct SignalChunk {
    pub session_id: String,
    pub channel_names: Vec<String>,
    /// Canais ausentes neste chunk (bitmap nominal; vazio = nenhum).
    pub missing_channels: Vec<String>,
    /// Escala física por canal (µV por unidade i16; vazio = 1.0 em todos os canais).
    pub channel_scales: Vec<f32>,
    /// Offset físico por canal (µV em i16 == 0; vazio = 0.0 em todos os canais).
    pub channel_offsets: Vec<f32>,
    /// Índice/total de shards intra-sessão (0/1 = sem sharding).
    pub shard_index: u32,
    pub shard_count: u32,
    pub sample_rate_hz: f64,
    pub start_device_ts_ns: i64,
    pub start_ingest_ts_ns: i64,
    pub end_device_ts_ns: i64,
    /// Channel-major: `data[channel * n_samples_per_channel + amostra]`.
    pub data: Vec<i16>,
}

impl SignalChunk {
    pub fn n_channels(&self) -> usize {
        self.channel_names.len()
    }

    pub fn n_samples_per_channel(&self) -> usize {
        if self.n_channels() == 0 {
            0
        } else {
            self.data.len() / self.n_channels()
        }
    }

    pub fn channel(&self, channel: usize) -> &[i16] {
        let s = self.n_samples_per_channel();
        &self.data[channel * s..(channel + 1) * s]
    }

    /// Fator de escala física (µV/unidade i16) do canal; padrão `1.0`.
    pub fn scale_of(&self, channel: usize) -> f32 {
        self.channel_scales.get(channel).copied().filter(|&s| s > 0.0).unwrap_or(1.0)
    }

    /// Offset físico (µV) do canal; padrão `0.0`.
    pub fn offset_of(&self, channel: usize) -> f32 {
        self.channel_offsets.get(channel).copied().unwrap_or(0.0)
    }

    /// Amostras do canal convertidas para valores físicos (`f32` em µV):
    /// `uv = raw_i16 * scale + offset`.
    pub fn channel_uv(&self, channel: usize) -> Vec<f32> {
        let scale = self.scale_of(channel);
        let offset = self.offset_of(channel);
        self.channel(channel).iter().map(|&x| x as f32 * scale + offset).collect()
    }

    pub fn raw_bytes(&self) -> usize {
        self.data.len() * 2
    }

    /// Extrai `[start, start+len)` amostras de cada canal (janela temporal).
    pub fn slice_samples(&self, start: usize, len: usize) -> Result<SignalChunk, CoreError> {
        let total = self.n_samples_per_channel();
        if start.checked_add(len).map_or(true, |end| end > total) {
            return Err(CoreError::InvalidDimensions(format!(
                "janela [{start}, {}) fora de {total} amostras/canal",
                start + len
            )));
        }
        let mut data = Vec::with_capacity(self.n_channels() * len);
        for c in 0..self.n_channels() {
            data.extend_from_slice(&self.channel(c)[start..start + len]);
        }
        let dt_per_sample = 1e9 / self.sample_rate_hz;
        Ok(SignalChunk {
            session_id: self.session_id.clone(),
            channel_names: self.channel_names.clone(),
            missing_channels: self.missing_channels.clone(),
            channel_scales: self.channel_scales.clone(),
            channel_offsets: self.channel_offsets.clone(),
            shard_index: self.shard_index,
            shard_count: self.shard_count,
            sample_rate_hz: self.sample_rate_hz,
            start_device_ts_ns: self.start_device_ts_ns + (start as f64 * dt_per_sample) as i64,
            start_ingest_ts_ns: self.start_ingest_ts_ns + (start as f64 * dt_per_sample) as i64,
            end_device_ts_ns: self.start_device_ts_ns
                + ((start + len) as f64 * dt_per_sample) as i64,
            data,
        })
    }
}

/// Quantiza um canal em valores físicos (`f32` em µV/mV) para `i16` preservando
/// toda a faixa dinâmica de 16 bits, retornando `(amostras_i16, scale, offset)`.
/// Reconstrução: `x_phys ≈ i16 * scale + offset`.
pub fn quantize_channel_f32(samples: &[f32]) -> (Vec<i16>, f32, f32) {
    if samples.is_empty() {
        return (Vec::new(), 1.0, 0.0);
    }
    let (mut min_v, mut max_v) = (f32::INFINITY, f32::NEG_INFINITY);
    for &x in samples {
        if x.is_finite() {
            if x < min_v { min_v = x; }
            if x > max_v { max_v = x; }
        }
    }
    if !min_v.is_finite() || !max_v.is_finite() {
        return (vec![0i16; samples.len()], 1.0, 0.0);
    }
    let span = (max_v - min_v) as f64;
    let offset = ((max_v as f64 + min_v as f64) * 0.5) as f32;
    if span <= 1e-12 {
        return (vec![0i16; samples.len()], 1.0, offset);
    }
    // Usa ±32000 (abaixo do limiar de clipping 32760) p/ não disparar falso clipping.
    let scale = (span / 64000.0) as f32;
    let inv = 1.0 / scale as f64;
    let quantized: Vec<i16> = samples
        .iter()
        .map(|&x| {
            let v = if x.is_finite() { ((x as f64 - offset as f64) * inv).round() } else { 0.0 };
            v.clamp(-32000.0, 32000.0) as i16
        })
        .collect();
    (quantized, scale, offset)
}

/// Relógio duplo: converte tempo do dispositivo para o tempo de ingestão.
///
/// `ingest = anchor_ingest + (device - anchor_device) * (1 + drift_ppm*1e-6)`
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct ClockSync {
    pub anchor_device_ns: i64,
    pub anchor_ingest_ns: i64,
    pub drift_ppm: f64,
}

impl ClockSync {
    pub fn new(anchor_device_ns: i64, anchor_ingest_ns: i64) -> Self {
        Self { anchor_device_ns, anchor_ingest_ns, drift_ppm: 0.0 }
    }

    pub fn with_drift_ppm(mut self, drift_ppm: f64) -> Self {
        self.drift_ppm = drift_ppm;
        self
    }

    pub fn device_to_ingest(&self, device_ts_ns: i64) -> i64 {
        let dt = (device_ts_ns - self.anchor_device_ns) as f64;
        self.anchor_ingest_ns + (dt * (1.0 + self.drift_ppm * 1e-6)) as i64
    }

    /// Estima offset+drift por regressão linear (mínimos quadrados) de pares
    /// `(device_ts, ingest_ts)`. Exige ≥2 pares com device_ts distintos.
    pub fn estimate(pairs: &[(i64, i64)]) -> Result<Self, CoreError> {
        if pairs.len() < 2 {
            return Err(CoreError::InvalidClock("regressão exige ≥ 2 pares".into()));
        }
        let n = pairs.len() as f64;
        let mean_x = pairs.iter().map(|p| p.0 as f64).sum::<f64>() / n;
        let mean_y = pairs.iter().map(|p| p.1 as f64).sum::<f64>() / n;
        let mut sxy = 0.0;
        let mut sxx = 0.0;
        for (x, y) in pairs {
            let dx = *x as f64 - mean_x;
            sxy += dx * (*y as f64 - mean_y);
            sxx += dx * dx;
        }
        if sxx <= 0.0 {
            return Err(CoreError::InvalidClock("device_ts sem variação".into()));
        }
        let slope = sxy / sxx; // ingest por device
        let first = pairs[0];
        Ok(Self {
            anchor_device_ns: first.0,
            anchor_ingest_ns: first.1,
            drift_ppm: (slope - 1.0) * 1e6,
        })
    }
}

/// Estatísticas/zone map pré-computadas por bloco (canal) de segmento.
/// Decidem pruning **antes** da descompressão.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct ChannelStats {
    pub rms: f64,
    pub peak_to_peak: i32,
    /// Fração de amostras com |x| ≥ 32760 (saturação do ADC i16).
    pub clipping_ratio: f64,
    pub flatline: bool,
    /// Potência normalizada do Goertzel em 50 Hz / 60 Hz (0..=1 aprox.).
    pub line_noise_50_hz: f64,
    pub line_noise_60_hz: f64,
    /// Esboço espectral: [delta 1–4, theta 4–8, alpha/mu 8–13, beta 13–30, gamma 30–80] Hz.
    pub bandpower: [f64; 5],
}

impl Default for ChannelStats {
    fn default() -> Self {
        Self {
            rms: 0.0,
            peak_to_peak: 0,
            clipping_ratio: 1.0,
            flatline: true,
            line_noise_50_hz: 0.0,
            line_noise_60_hz: 0.0,
            bandpower: [0.0; 5],
        }
    }
}

/// Nomes padrão de canais de EEG quando só há a contagem.
pub fn default_channel_names(n: usize) -> Vec<String> {
    (0..n).map(|i| format!("CH{:03}", i + 1)).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn frame_valida_dimensoes() {
        assert!(Frame::new(0, 0, 0, 2, 3, vec![1, 2, 3]).is_err());
        let f = Frame::new(0, 0, 0, 2, 3, vec![1, 2, 3, 4, 5, 6]).unwrap();
        assert_eq!(f.channel(1), &[4, 5, 6]);
    }

    #[test]
    fn clock_estima_drift() {
        // drift +100 ppm: ingest anda 100 ns a mais a cada 1 ms de device
        let mut pairs = Vec::new();
        for i in 0..100 {
            let d = i * 1_000_000;
            let ing = 5_000 + d + d / 10_000; // +100ppm
            pairs.push((d, ing));
        }
        let c = ClockSync::estimate(&pairs).unwrap();
        assert!((c.drift_ppm - 100.0).abs() < 1.0, "drift={}", c.drift_ppm);
        let converted = c.device_to_ingest(pairs[50].0);
        assert!((converted - pairs[50].1).abs() <= 2);
    }

    #[test]
    fn chunk_slice() {
        let chunk = SignalChunk {
            session_id: "s1".into(),
            channel_names: vec!["A".into(), "B".into()],
            missing_channels: Vec::new(),
            channel_scales: Vec::new(),
            channel_offsets: Vec::new(),
            shard_index: 0,
            shard_count: 1,
            sample_rate_hz: 1000.0,
            start_device_ts_ns: 0,
            start_ingest_ts_ns: 0,
            end_device_ts_ns: 10_000_000,
            data: vec![0, 1, 2, 3, 10, 11, 12, 13],
        };
        let w = chunk.slice_samples(1, 2).unwrap();
        assert_eq!(w.channel(0), &[1, 2]);
        assert_eq!(w.channel(1), &[11, 12]);
        assert!(chunk.slice_samples(3, 2).is_err());
    }

    #[test]
    fn quantize_preserva_sub_uv_e_mv() {
        // Sub-microvolt EEG (0.001..0.5 µV)
        let sub_uv: Vec<f32> = (0..100).map(|i| 0.005 * i as f32).collect();
        let (q, sc, off) = quantize_channel_f32(&sub_uv);
        for (orig, &raw) in sub_uv.iter().zip(q.iter()) {
            let back = raw as f32 * sc + off;
            assert!((orig - back).abs() < 1e-4, "orig={orig} back={back}");
        }
    }
}
