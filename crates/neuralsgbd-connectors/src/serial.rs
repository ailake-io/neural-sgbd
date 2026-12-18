//! OpenBCI Cyton/Daisy via USB serial (feature `serial`).
//!
//! Protocolo: abrir a porta a 115200 8N1, enviar `b` (begin streaming),
//! receber pacotes de 33 bytes `0xA0 … 0xC0` a 250 Hz (125 Hz com Daisy).
//! Enviar `s` para parar. O parser de pacote é o mesmo do UDP
//! (`parse_openbci_packet`), testado sem hardware.

use super::{frame_from_channels, openbci_names, parse_openbci_packet, DeviceInfo, NeuroSource, OPENBCI_PACKET_LEN};
use neuralsgbd_core::Frame;
use std::io::{self, Read, Write};

pub struct OpenBciSerialSource {
    port: Box<dyn serialport::SerialPort>,
    channels: usize,
    sample_rate_hz: f64,
    batch_samples: usize,
    seq: u64,
    sample_index: u64,
}

impl OpenBciSerialSource {
    pub fn open(device: &str) -> io::Result<Self> {
        Self::open_with(device, 8, 250.0, 25)
    }

    pub fn open_with(device: &str, channels: usize, sample_rate_hz: f64, batch_samples: usize) -> io::Result<Self> {
        let mut port = serialport::new(device, 115_200)
            .timeout(std::time::Duration::from_secs(5))
            .open()
            .map_err(|e| io::Error::new(io::ErrorKind::Other, format!("serial {device}: {e}")))?;
        port.write_all(b"b")?; // begin streaming
        port.flush()?;
        Ok(Self {
            port,
            channels,
            sample_rate_hz,
            batch_samples: batch_samples.max(1),
            seq: 0,
            sample_index: 0,
        })
    }

    fn read_packet(&mut self) -> io::Result<(u8, [i16; 8])> {
        let mut byte = [0u8; 1];
        loop {
            self.port.read_exact(&mut byte)?;
            if byte[0] != 0xA0 {
                continue;
            }
            let mut rest = [0u8; OPENBCI_PACKET_LEN - 1];
            self.port.read_exact(&mut rest)?;
            let mut pkt = Vec::with_capacity(OPENBCI_PACKET_LEN);
            pkt.push(0xA0);
            pkt.extend_from_slice(&rest);
            if let Some(parsed) = parse_openbci_packet(&pkt) {
                return Ok(parsed);
            }
            // footer inválido: continua procurando o próximo 0xA0
        }
    }
}

impl NeuroSource for OpenBciSerialSource {
    fn channel_names(&self) -> Vec<String> { openbci_names(self.channels) }
    fn sample_rate_hz(&self) -> f64 { self.sample_rate_hz }
    fn device_info(&self) -> DeviceInfo {
        DeviceInfo {
            id: "openbci-cyton",
            name: "OpenBCI Cyton/Daisy (USB)",
            connection: "serial 115200",
            detail: "envia 'b' ao abrir; pacotes 0xA0…0xC0 a 250 Hz",
        }
    }
    fn next_frame(&mut self) -> io::Result<Option<Frame>> {
        let mut channels: Vec<Vec<i16>> = vec![Vec::with_capacity(self.batch_samples); self.channels];
        while channels[0].len() < self.batch_samples {
            let (_, vals) = self.read_packet()?;
            for c in 0..self.channels.min(8) {
                channels[c].push(vals[c]);
            }
            for c in self.channels.min(8)..self.channels {
                channels[c].push(0);
            }
        }
        let device_ts = (self.sample_index as f64 * 1e9 / self.sample_rate_hz) as i64;
        self.sample_index += channels[0].len() as u64;
        let frame = frame_from_channels(self.seq, device_ts, device_ts, &channels)?;
        self.seq += 1;
        Ok(Some(frame))
    }
}

impl Drop for OpenBciSerialSource {
    fn drop(&mut self) {
        let _ = self.port.write_all(b"s"); // stop streaming
        let _ = self.port.flush();
    }
}
