//! Conectores de equipamentos de neurofisiologia/BCI.
//!
//! Uma trait só — [`NeuroSource`] — é tudo o que o gravador (`record`) precisa:
//! qualquer fonte (hardware real, arquivo, sintética) produz `Frame`s no mesmo
//! caminho durável WAL→segmentos. Ver `docs/EQUIPAMENTOS.md` para a matriz.
//!
//! Fontes incluídas:
//! - [`OpenBciUdpSource`] — OpenBCI WiFi Shield (UDP), std apenas.
//! - `OpenBciSerialSource` — OpenBCI Cyton/Daisy via USB serial (feature `serial`).
//! - [`CsvSource`] — exportações CSV (OpenBCI GUI, Muse, BITalino, …).
//! - [`SyntheticSource`] — sinal determinístico (testes/desenvolvimento).
//!
//! LSL (Lab Streaming Layer) é o padrão de interop dos laboratórios: quando o
//! software do fabricante publica via LSL, o caminho hoje é `scripts/lsl_to_csv.py`
//! → `CsvSource` (ou importação EDF). Um `LslSource` nativo via liblsl entra
//! como feature opcional quando a lib do sistema estiver disponível — a trait
//! já é o ponto de encaixe.

#[cfg(feature = "serial")]
pub mod serial;
#[cfg(feature = "serial")]
pub use serial::OpenBciSerialSource;
#[cfg(feature = "lsl")]
pub mod lsl;
#[cfg(feature = "lsl")]
pub use lsl::LslSource;

use neuralsgbd_core::Frame;
use std::io::{self, BufRead, BufReader, Read};

#[derive(Debug, Clone)]
pub struct DeviceInfo {
    pub id: &'static str,
    pub name: &'static str,
    pub connection: &'static str,
    pub detail: &'static str,
}

/// Fonte de frames de neurodados (hardware, arquivo ou sintética).
pub trait NeuroSource: Send {
    fn channel_names(&self) -> Vec<String>;
    fn sample_rate_hz(&self) -> f64;
    fn device_info(&self) -> DeviceInfo;
    /// Próximo quadro (batch de amostras channel-major); `Ok(None)` = fim do stream.
    fn next_frame(&mut self) -> io::Result<Option<Frame>>;
}

fn frame_from_channels(
    seq: u64,
    device_ts_ns: i64,
    ingest_ts_ns: i64,
    channels: &[Vec<i16>],
) -> io::Result<Frame> {
    let nch = channels.len();
    let ns = channels.first().map(|c| c.len()).unwrap_or(0);
    if channels.iter().any(|c| c.len() != ns) {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "canais com comprimentos divergentes"));
    }
    let mut data = Vec::with_capacity(nch * ns);
    for c in channels {
        data.extend_from_slice(c);
    }
    Ok(Frame {
        seq,
        device_ts_ns,
        ingest_ts_ns,
        n_channels: nch as u16,
        n_samples: ns as u16,
        data,
    })
}

// ---------------- OpenBCI (Cyton / WiFi Shield) ----------------

/// Fator counts→µV do Cyton (ADS1299, ganho 24, Vref 4.5V): ≈0.02235 µV/count.
pub const OPENBCI_UV_PER_COUNT: f64 = 4.5 / (8_388_607.0 * 24.0) * 1e6;
pub const OPENBCI_PACKET_LEN: usize = 33;

/// Analisa um pacote OpenBCI de 33 bytes:
/// `0xA0 | id u8 | 8 canais × 24 bits BE | 3 aux × 16 bits | 0xC0`.
/// Retorna `(sample_id, [canais em µV])` ou `None` se magic/footer inválidos.
pub fn parse_openbci_packet(pkt: &[u8]) -> Option<(u8, [i16; 8])> {
    if pkt.len() != OPENBCI_PACKET_LEN || pkt[0] != 0xA0 || pkt[32] != 0xC0 {
        return None;
    }
    let mut out = [0i16; 8];
    for c in 0..8 {
        let b = &pkt[2 + c * 3..2 + c * 3 + 3];
        let mut v = ((b[0] as i32) << 16) | ((b[1] as i32) << 8) | b[2] as i32;
        if v & 0x800000 != 0 {
            v -= 0x1000000; // complemento de dois 24 bits
        }
        out[c] = (v as f64 * OPENBCI_UV_PER_COUNT).round().clamp(i16::MIN as f64, i16::MAX as f64) as i16;
    }
    Some((pkt[1], out))
}

/// Monta um pacote OpenBCI de 33 bytes a partir de contagens brutas ADS1299
/// (inverso de `parse_openbci_packet`) — usado pelo simulador de dispositivo.
pub fn build_openbci_packet(sample_id: u8, counts: &[i32; 8]) -> [u8; OPENBCI_PACKET_LEN] {
    let mut pkt = [0u8; OPENBCI_PACKET_LEN];
    pkt[0] = 0xA0;
    pkt[1] = sample_id;
    for (c, &v) in counts.iter().enumerate() {
        let u = (v as u32) & 0xFF_FFFF;
        pkt[2 + c * 3] = (u >> 16) as u8;
        pkt[2 + c * 3 + 1] = (u >> 8) as u8;
        pkt[2 + c * 3 + 2] = u as u8;
    }
    pkt[32] = 0xC0;
    pkt
}

/// µV → contagens ADS1299 (inverso de `OPENBCI_UV_PER_COUNT`, ganho 24).
pub fn uv_to_openbci_counts(uv: f64) -> i32 {
    (uv / OPENBCI_UV_PER_COUNT).round() as i32
}

fn openbci_names(n: usize) -> Vec<String> {
    (1..=n).map(|i| format!("EEG{i}")).collect()
}

/// Fonte UDP do OpenBCI WiFi Shield. Binda `addr` (ex.: `0.0.0.0:12345`,
/// mesma porta configurada no shield) e agrupa pacotes em frames de
/// `batch_samples`. Taxa padrão 250 Hz (Cyton) — configure `sample_rate_hz`.
pub struct OpenBciUdpSource {
    socket: std::net::UdpSocket,
    channels: usize,
    sample_rate_hz: f64,
    batch_samples: usize,
    seq: u64,
    sample_index: u64,
    pending: Vec<u8>,
}

impl OpenBciUdpSource {
    pub fn bind(addr: &str) -> io::Result<Self> {
        Self::bind_with(addr, 8, 250.0, 25)
    }

    pub fn bind_with(addr: &str, channels: usize, sample_rate_hz: f64, batch_samples: usize) -> io::Result<Self> {
        let socket = std::net::UdpSocket::bind(addr)?;
        Ok(Self {
            socket,
            channels,
            sample_rate_hz,
            batch_samples: batch_samples.max(1),
            seq: 0,
            sample_index: 0,
            pending: Vec::new(),
        })
    }

    pub fn local_addr(&self) -> io::Result<std::net::SocketAddr> {
        self.socket.local_addr()
    }
}

impl NeuroSource for OpenBciUdpSource {
    fn channel_names(&self) -> Vec<String> { openbci_names(self.channels) }
    fn sample_rate_hz(&self) -> f64 { self.sample_rate_hz }
    fn device_info(&self) -> DeviceInfo {
        DeviceInfo {
            id: "openbci-wifi",
            name: "OpenBCI WiFi Shield (Cyton)",
            connection: "UDP",
            detail: "configure o shield para enviar para este host:porta (fallback Cyton via serial: feature `serial`)",
        }
    }
    fn next_frame(&mut self) -> io::Result<Option<Frame>> {
        let mut channels: Vec<Vec<i16>> = vec![Vec::with_capacity(self.batch_samples); self.channels];
        let mut buf = vec![0u8; 8192];
        while channels[0].len() < self.batch_samples {
            if self.pending.len() < OPENBCI_PACKET_LEN {
                let (n, _) = self.socket.recv_from(&mut buf)?;
                self.pending.extend_from_slice(&buf[..n]);
            }
            // consome pacotes completos do buffer (resincroniza em 0xA0)
            while self.pending.len() >= OPENBCI_PACKET_LEN && channels[0].len() < self.batch_samples {
                if self.pending[0] != 0xA0 {
                    self.pending.remove(0);
                    continue;
                }
                let pkt: Vec<u8> = self.pending.drain(..OPENBCI_PACKET_LEN).collect();
                if let Some((_, vals)) = parse_openbci_packet(&pkt) {
                    for c in 0..self.channels.min(8) {
                        channels[c].push(vals[c]);
                    }
                    for c in self.channels.min(8)..self.channels {
                        channels[c].push(0);
                    }
                }
            }
        }
        let device_ts = (self.sample_index as f64 * 1e9 / self.sample_rate_hz) as i64;
        self.sample_index += channels[0].len() as u64;
        let frame = frame_from_channels(self.seq, device_ts, device_ts, &channels)?;
        self.seq += 1;
        Ok(Some(frame))
    }
}

// ---------------- CSV (exportações de equipamentos) ----------------

/// Fonte CSV: primeira linha = nomes dos canais; cada linha seguinte é uma
/// amostra (valores em µV float ou int). Aceita `;` ou `,` como separador.
pub struct CsvSource {
    reader: BufReader<std::fs::File>,
    names: Vec<String>,
    sample_rate_hz: f64,
    batch_samples: usize,
    seq: u64,
    sample_index: u64,
    delimiter: char,
    /// Replay em tempo real (ritmo de dispositivo) quando `true`.
    paced: bool,
    started: Option<std::time::Instant>,
}

impl CsvSource {
    pub fn open(path: impl AsRef<std::path::Path>, sample_rate_hz: f64, batch_samples: usize) -> io::Result<Self> {
        Self::open_inner(path, sample_rate_hz, batch_samples, false)
    }

    /// Como `open`, mas entrega frames no ritmo real da taxa de amostragem
    /// (simula dispositivo ao vivo p/ testes de sincronismo/ALIGN).
    pub fn open_paced(path: impl AsRef<std::path::Path>, sample_rate_hz: f64, batch_samples: usize) -> io::Result<Self> {
        Self::open_inner(path, sample_rate_hz, batch_samples, true)
    }

    fn open_inner(path: impl AsRef<std::path::Path>, sample_rate_hz: f64, batch_samples: usize, paced: bool) -> io::Result<Self> {
        let file = std::fs::File::open(path)?;
        let mut reader = BufReader::new(file);
        let mut header = String::new();
        reader.read_line(&mut header)?;
        let delimiter = if header.contains(';') { ';' } else { ',' };
        let names: Vec<String> = header.trim().split(delimiter)
            .map(|s| s.trim().trim_matches('"').to_string()).collect();
        if names.is_empty() || names.iter().any(|n| n.is_empty()) {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "CSV: cabeçalho de canais inválido"));
        }
        Ok(Self {
            reader, names, sample_rate_hz,
            batch_samples: batch_samples.max(1),
            seq: 0, sample_index: 0, delimiter, paced, started: None,
        })
    }
}

impl NeuroSource for CsvSource {
    fn channel_names(&self) -> Vec<String> { self.names.clone() }
    fn sample_rate_hz(&self) -> f64 { self.sample_rate_hz }
    fn device_info(&self) -> DeviceInfo {
        DeviceInfo {
            id: "csv",
            name: "Arquivo CSV (exportação de equipamento)",
            connection: "arquivo",
            detail: "cabeçalho com nomes dos canais; colunas em µV",
        }
    }
    fn next_frame(&mut self) -> io::Result<Option<Frame>> {
        let mut channels: Vec<Vec<i16>> = vec![Vec::new(); self.names.len()];
        let mut line = String::new();
        while channels[0].len() < self.batch_samples {
            line.clear();
            let n = self.reader.read_line(&mut line)?;
            if n == 0 {
                if self.seq == 0 && channels[0].is_empty() {
                    // arquivo só com cabeçalho: stream vazio, não erro
                }
                break;
            }
            let trimmed = line.trim();
            if trimmed.is_empty() { continue; }
            let vals: Vec<&str> = trimmed.split(self.delimiter).collect();
            if vals.len() < self.names.len() {
                return Err(io::Error::new(io::ErrorKind::InvalidData,
                    format!("CSV: linha com {} colunas, esperado {}", vals.len(), self.names.len())));
            }
            for c in 0..self.names.len() {
                let v: f64 = vals[c].trim().parse()
                    .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, format!("CSV: valor não-numérico '{}'", vals[c])))?;
                channels[c].push(v.round().clamp(i16::MIN as f64, i16::MAX as f64) as i16);
            }
        }
        if channels[0].is_empty() {
            return Ok(None);
        }
        let device_ts = (self.sample_index as f64 * 1e9 / self.sample_rate_hz) as i64;
        self.sample_index += channels[0].len() as u64;
        if self.paced {
            let start = *self.started.get_or_insert_with(std::time::Instant::now);
            let due = start + std::time::Duration::from_secs_f64(
                self.sample_index as f64 / self.sample_rate_hz);
            let now = std::time::Instant::now();
            if due > now {
                std::thread::sleep(due - now);
            }
        }
        let frame = frame_from_channels(self.seq, device_ts, device_ts, &channels)?;
        self.seq += 1;
        Ok(Some(frame))
    }
}

// ---------------- Sintética ----------------

/// Fonte sintética determinística (mesmo gerador dos testes/benchmarks).
pub struct SyntheticSource {
    channels: Vec<Vec<i16>>,
    names: Vec<String>,
    sample_rate_hz: f64,
    batch_samples: usize,
    pos: usize,
    seq: u64,
}

impl SyntheticSource {
    pub fn new(channels: usize, sample_rate_hz: f64, seconds: usize, batch_samples: usize) -> Self {
        let total = (sample_rate_hz as usize) * seconds;
        let chs: Vec<Vec<i16>> = (0..channels)
            .map(|c| neuralsgbd_dsp::synthetic_channel(total, sample_rate_hz, c, 8000.0, 42))
            .collect();
        Self {
            channels: chs,
            names: openbci_names(channels),
            sample_rate_hz,
            batch_samples: batch_samples.max(1),
            pos: 0,
            seq: 0,
        }
    }
}

impl NeuroSource for SyntheticSource {
    fn channel_names(&self) -> Vec<String> { self.names.clone() }
    fn sample_rate_hz(&self) -> f64 { self.sample_rate_hz }
    fn device_info(&self) -> DeviceInfo {
        DeviceInfo { id: "synthetic", name: "Sinal sintético", connection: "interno", detail: "senos + ruído determinístico, para teste" }
    }
    fn next_frame(&mut self) -> io::Result<Option<Frame>> {
        if self.channels.is_empty() || self.pos >= self.channels[0].len() {
            return Ok(None);
        }
        let ns = self.batch_samples.min(self.channels[0].len() - self.pos);
        let slice: Vec<Vec<i16>> = self.channels.iter().map(|c| c[self.pos..self.pos + ns].to_vec()).collect();
        let device_ts = (self.pos as f64 * 1e9 / self.sample_rate_hz) as i64;
        self.pos += ns;
        let frame = frame_from_channels(self.seq, device_ts, device_ts, &slice)?;
        self.seq += 1;
        Ok(Some(frame))
    }
}

// ---------------- TCP live stream (ponte universal de baixa latência) ----------------

/// Fonte TCP streaming (`std` puro, zero deps): abre um listener em `addr`
/// (ex.: `127.0.0.1:16572`) e aceita um produtor externo (ponte LSL, BrainFlow,
/// OpenBCI GUI, script Python/C++) enviando:
/// - 1ª linha: cabeçalho com nomes dos canais separados por vírgula (ex.: `Cz,Pz,Oz`)
/// - linhas seguintes: amostras por canal separadas por vírgula em µV.
pub struct TcpStreamSource {
    reader: BufReader<std::net::TcpStream>,
    names: Vec<String>,
    sample_rate_hz: f64,
    batch_samples: usize,
    seq: u64,
    sample_index: u64,
}

impl TcpStreamSource {
    pub fn accept(addr: &str, sample_rate_hz: f64, batch_samples: usize) -> io::Result<Self> {
        let listener = std::net::TcpListener::bind(addr)?;
        let (stream, _) = listener.accept()?;
        Self::from_stream(stream, sample_rate_hz, batch_samples)
    }

    pub fn from_stream(
        stream: std::net::TcpStream,
        sample_rate_hz: f64,
        batch_samples: usize,
    ) -> io::Result<Self> {
        let mut reader = BufReader::new(stream);
        let mut header = String::new();
        reader.read_line(&mut header)?;
        let names: Vec<String> = header
            .trim()
            .split(',')
            .map(|s| s.trim().trim_matches('"').to_string())
            .filter(|s| !s.is_empty())
            .collect();
        if names.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "TCP stream: 1ª linha deve conter os nomes dos canais separados por vírgula",
            ));
        }
        Ok(Self {
            reader,
            names,
            sample_rate_hz,
            batch_samples: batch_samples.max(1),
            seq: 0,
            sample_index: 0,
        })
    }
}

impl NeuroSource for TcpStreamSource {
    fn channel_names(&self) -> Vec<String> {
        self.names.clone()
    }
    fn sample_rate_hz(&self) -> f64 {
        self.sample_rate_hz
    }
    fn device_info(&self) -> DeviceInfo {
        DeviceInfo {
            id: "tcp-stream",
            name: "Stream TCP ao vivo (ponte LSL / BrainFlow / custom)",
            connection: "TCP",
            detail: "1ª linha = nomes dos canais CSV; linhas seguintes = amostras em µV",
        }
    }
    fn next_frame(&mut self) -> io::Result<Option<Frame>> {
        let mut channels: Vec<Vec<i16>> = vec![Vec::with_capacity(self.batch_samples); self.names.len()];
        let mut line = String::new();
        while channels[0].len() < self.batch_samples {
            line.clear();
            let n = self.reader.read_line(&mut line)?;
            if n == 0 {
                break;
            }
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            let vals: Vec<&str> = trimmed.split(',').collect();
            if vals.len() < self.names.len() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("TCP stream: {} colunas, esperado {}", vals.len(), self.names.len()),
                ));
            }
            for c in 0..self.names.len() {
                let v: f64 = vals[c].trim().parse().map_err(|_| {
                    io::Error::new(io::ErrorKind::InvalidData, format!("TCP stream: valor inválido '{}'", vals[c]))
                })?;
                channels[c].push(v.round().clamp(i16::MIN as f64, i16::MAX as f64) as i16);
            }
        }
        if channels[0].is_empty() {
            return Ok(None);
        }
        let device_ts = (self.sample_index as f64 * 1e9 / self.sample_rate_hz) as i64;
        self.sample_index += channels[0].len() as u64;
        let frame = frame_from_channels(self.seq, device_ts, device_ts, &channels)?;
        self.seq += 1;
        Ok(Some(frame))
    }
}

/// Matriz de equipamentos suportados/planejados (ver docs/EQUIPAMENTOS.md).
pub fn supported_devices() -> Vec<DeviceInfo> {
    vec![
        DeviceInfo { id: "openbci-cyton", name: "OpenBCI Cyton/Daisy (USB)", connection: "serial 115200 (feature `serial`)", detail: "protocolo binário 0xA0…0xC0; parser testado com pacotes gravados" },
        DeviceInfo { id: "openbci-wifi", name: "OpenBCI WiFi Shield", connection: "UDP", detail: "mesmo pacote do Cyton via datagramas UDP" },
        DeviceInfo { id: "tcp-stream", name: "Stream TCP ao vivo (ponte universal)", connection: "TCP (`tcp:<host:porta>`)", detail: "baixa latência sem lib C; recebe LSL, BrainFlow, Python/C++ em tempo real" },
        DeviceInfo { id: "lsl", name: "Lab Streaming Layer (nativo liblsl)", connection: "LSL (`lsl:<nome>` ou `lsl:type:EEG`, feature `lsl`)", detail: "Intan RHX, g.tec, BrainProducts, Muse (MuseLSL); fallback universal via TCP/CSV" },
        DeviceInfo { id: "csv", name: "Qualquer equipamento que exporte CSV", connection: "arquivo", detail: "OpenBCI GUI, Muse, BITalino (conversão), Neurosity…" },
        DeviceInfo { id: "edf", name: "Qualquer equipamento que exporte EDF/EDF+", connection: "arquivo (import)", detail: "BrainProducts, g.tec, Intan, Nihon Kohden…" },
        DeviceInfo { id: "synthetic", name: "Sinal sintético", connection: "interno", detail: "desenvolvimento/testes" },
    ]
}

// mantém Read importado para leitores futuros (serial) sem warning de uso
#[allow(dead_code)]
fn _assert_read<T: Read>(_: &T) {}
#[allow(dead_code)]
fn _assert_bufread<T: BufRead>(_: &T) {}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_packet(id: u8, counts: [i32; 8]) -> Vec<u8> {
        let mut p = vec![0xA0, id];
        for v in counts {
            let u = v as u32 as u32 & 0xFFFFFF;
            p.extend_from_slice(&[(u >> 16) as u8, (u >> 8) as u8, u as u8]);
        }
        p.extend_from_slice(&[0, 0, 0, 0, 0, 0, 0xC0]);
        p
    }

    #[test]
    fn parse_openbci_valores_conhecidos() {
        let pkt = sample_packet(7, [100000, -100000, 0, 1, -1, 8388607, -8388608, 50]);
        let (id, vals) = parse_openbci_packet(&pkt).unwrap();
        assert_eq!(id, 7);
        // 100000 counts × 0.02235 µV ≈ 2235 µV
        assert!((vals[0] as i32 - 2235).abs() <= 1, "vals[0]={}", vals[0]);
        assert!((vals[1] as i32 + 2235).abs() <= 1);
        assert_eq!(vals[2], 0);
        assert_eq!(vals[7], 1); // 50 counts ≈ 1.1 µV → 1
        // pacote inválido (footer errado)
        let mut bad = pkt.clone();
        *bad.last_mut().unwrap() = 0;
        assert!(parse_openbci_packet(&bad).is_none());
    }

    #[test]
    fn build_packet_roundtrip() {
        // faixa realista em µV-i16 (≤ ~32 mV); extremos de 24 bits saturam o i16 µV
        let counts = [100000, -100000, 0, 1, -1, 500000, -500000, 50];
        let pkt = build_openbci_packet(7, &counts);
        let (id, uv) = parse_openbci_packet(&pkt).unwrap();
        assert_eq!(id, 7);
        for (c, &v) in counts.iter().enumerate() {
            let back = uv_to_openbci_counts(uv[c] as f64);
            // ida/volta via µV inteiro: quantização de 1µV ≈ 45 counts ⇒ erro ≤ ~23
            assert!((back - v).abs() <= 25, "canal {c}: {v} -> {}µV -> {back}", uv[c]);
        }
    }

    #[test]
    fn udp_openbci_loopback() {
        // porta efêmera: bind indireto via source em 127.0.0.1:0 não expõe a porta;
        // usamos uma porta alta fixa improvável e liberamos logo em seguida.
        let addr = "127.0.0.1:54321";
        let mut src = OpenBciUdpSource::bind_with(addr, 8, 250.0, 4).unwrap();
        let sender = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        let mut payload = Vec::new();
        for i in 0..4u8 {
            payload.extend(sample_packet(i, [1000 * (i as i32 + 1); 8]));
        }
        sender.send_to(&payload, addr).unwrap();
        let frame = src.next_frame().unwrap().unwrap();
        assert_eq!(frame.n_channels, 8);
        assert_eq!(frame.n_samples, 4);
        assert_eq!(frame.channel(0).len(), 4);
        assert!(frame.channel(0)[3] > frame.channel(0)[0]);
    }

    #[test]
    fn csv_source_bom() {
        let path = std::env::temp_dir().join(format!("nsdb_csv_{}.csv", std::process::id()));
        std::fs::write(&path, "Cz,Pz\n1.5,-2.5\n3,4\n").unwrap();
        let mut src = CsvSource::open(&path, 250.0, 10).unwrap();
        assert_eq!(src.channel_names(), vec!["Cz", "Pz"]);
        let f = src.next_frame().unwrap().unwrap();
        assert_eq!(f.channel(0), &[2, 3]); // 1.5 → 2 (metade p/ longe de zero)
        assert_eq!(f.channel(1), &[-3, 4]); // -2.5 → -3
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn synthetic_termina() {
        let mut src = SyntheticSource::new(4, 100.0, 1, 25);
        let f1 = src.next_frame().unwrap().unwrap();
        assert_eq!(f1.n_samples, 25);
        let mut n = 1;
        while src.next_frame().unwrap().is_some() { n += 1; }
        assert_eq!(n, 4);
    }

    #[test]
    fn tcp_source_loopback() {
        use std::io::Write as _;
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let writer = std::thread::spawn(move || {
            let mut s = std::net::TcpStream::connect(addr).unwrap();
            writeln!(s, "Cz,Pz").unwrap();
            writeln!(s, "10.2,-5.8").unwrap();
            writeln!(s, "20,30").unwrap();
            writeln!(s, "40,50").unwrap();
            s.flush().unwrap();
        });
        let (stream, _) = listener.accept().unwrap();
        let mut src = TcpStreamSource::from_stream(stream, 250.0, 2).unwrap();
        assert_eq!(src.channel_names(), vec!["Cz", "Pz"]);
        let f1 = src.next_frame().unwrap().unwrap();
        assert_eq!(f1.channel(0), &[10, 20]);
        assert_eq!(f1.channel(1), &[-6, 30]);
        let f2 = src.next_frame().unwrap().unwrap();
        assert_eq!(f2.channel(0), &[40]);
        assert_eq!(f2.channel(1), &[50]);
        assert!(src.next_frame().unwrap().is_none());
        writer.join().unwrap();
    }
}
