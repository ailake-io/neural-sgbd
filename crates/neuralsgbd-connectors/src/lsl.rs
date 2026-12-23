//! Conector nativo Lab Streaming Layer (feature `lsl`, requer `liblsl`).
//!
//! Resolve streams LSL por nome ou tipo (`EEG`, `EMG`, `Markers`, ...) e entrega
//! lotes contínuos de `Frame`s direto na trait [`NeuroSource`] sem ponte CSV.

use super::{frame_from_channels, DeviceInfo, NeuroSource};
use lsl::Pullable;
use neuralsgbd_core::Frame;
use std::io;

pub struct LslSource {
    inlet: lsl::StreamInlet,
    names: Vec<String>,
    sample_rate_hz: f64,
    batch_samples: usize,
    seq: u64,
    sample_index: u64,
}

impl LslSource {
    /// Resolve o primeiro stream LSL com `name == query` (ou `type == query` se
    /// `query` começar com `type:`), aguardando até `timeout_s` segundos.
    pub fn connect(query: &str, batch_samples: usize, timeout_s: f64) -> io::Result<Self> {
        let (prop, val) = match query.strip_prefix("type:") {
            Some(t) => ("type", t),
            None => ("name", query),
        };
        let streams = lsl::resolve_byprop(prop, val, 1, timeout_s)
            .map_err(|e| io::Error::new(io::ErrorKind::Other, format!("LSL resolve: {e:?}")))?;
        let info = streams.into_iter().next().ok_or_else(|| {
            io::Error::new(io::ErrorKind::NotFound, format!("stream LSL '{query}' não encontrado"))
        })?;
        let nch = info.channel_count() as usize;
        let rate = info.nominal_srate().max(1.0);
        let names = (1..=nch).map(|i| format!("LSL{i:03}")).collect();
        let inlet = lsl::StreamInlet::new(&info, 360, 0, true)
            .map_err(|e| io::Error::new(io::ErrorKind::Other, format!("LSL inlet: {e:?}")))?;
        Ok(Self {
            inlet,
            names,
            sample_rate_hz: rate,
            batch_samples: batch_samples.max(1),
            seq: 0,
            sample_index: 0,
        })
    }
}

impl NeuroSource for LslSource {
    fn channel_names(&self) -> Vec<String> {
        self.names.clone()
    }
    fn sample_rate_hz(&self) -> f64 {
        self.sample_rate_hz
    }
    fn device_info(&self) -> DeviceInfo {
        DeviceInfo {
            id: "lsl-native",
            name: "Lab Streaming Layer (nativo liblsl)",
            connection: "LSL (rede/local)",
            detail: "inlet direto liblsl via feature `lsl`",
        }
    }
    fn next_frame(&mut self) -> io::Result<Option<Frame>> {
        let nch = self.names.len();
        let mut channels: Vec<Vec<i16>> = vec![Vec::with_capacity(self.batch_samples); nch];
        let mut first_ts: Option<f64> = None;
        while channels[0].len() < self.batch_samples {
            let (sample, ts): (Vec<f32>, f64) = self
                .inlet
                .pull_sample(5.0)
                .map_err(|e| io::Error::new(io::ErrorKind::Other, format!("LSL pull: {e:?}")))?;
            if sample.is_empty() {
                if channels[0].is_empty() {
                    return Ok(None);
                }
                break;
            }
            if first_ts.is_none() && ts > 0.0 {
                first_ts = Some(ts);
            }
            for c in 0..nch {
                let v = sample.get(c).copied().unwrap_or(0.0);
                channels[c].push(v.round().clamp(i16::MIN as f32, i16::MAX as f32) as i16);
            }
        }
        let device_ts = first_ts
            .map(|t| (t * 1e9) as i64)
            .unwrap_or_else(|| (self.sample_index as f64 * 1e9 / self.sample_rate_hz) as i64);
        self.sample_index += channels[0].len() as u64;
        let frame = frame_from_channels(self.seq, device_ts, device_ts, &channels)?;
        self.seq += 1;
        Ok(Some(frame))
    }
}
