//! Write-Ahead Log append-only com CRC32 por registro (ADR-0005).
//!
//! Layout do registro (ver docs/SPEC.md §1):
//! `magic u32 | payload_len u32 | crc32 u32 | payload`
//! Payload: `version u8 | seq u64 | device_ts i64 | ingest_ts i64 |
//!           n_channels u16 | n_samples u16 | samples i16 LE channel-major`

use neuralsgbd_core::Frame;
use std::fs::{File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::Path;

pub const WAL_MAGIC: u32 = 0x4C41_574E; // "NWAL" LE
const WAL_VERSION: u8 = 1;
const HEADER_LEN: usize = 12; // magic + len + crc
const PAYLOAD_FIXED: usize = 1 + 8 + 8 + 8 + 2 + 2; // 29

#[cfg(feature = "io-uring")]
fn encode_payload(frame: &Frame) -> Vec<u8> {
    let mut buf = Vec::with_capacity(PAYLOAD_FIXED + frame.data.len() * 2);
    buf.push(WAL_VERSION);
    buf.extend_from_slice(&frame.seq.to_le_bytes());
    buf.extend_from_slice(&frame.device_ts_ns.to_le_bytes());
    buf.extend_from_slice(&frame.ingest_ts_ns.to_le_bytes());
    buf.extend_from_slice(&frame.n_channels.to_le_bytes());
    buf.extend_from_slice(&frame.n_samples.to_le_bytes());
    for &v in &frame.data {
        buf.extend_from_slice(&v.to_le_bytes());
    }
    buf
}

fn crc32(bytes: &[u8]) -> u32 {
    let mut h = crc32fast::Hasher::new();
    h.update(bytes);
    h.finalize()
}

fn decode_payload(payload: &[u8]) -> io::Result<Frame> {
    let invalid = |m: &str| io::Error::new(io::ErrorKind::InvalidData, m.to_string());
    if payload.len() < PAYLOAD_FIXED {
        return Err(invalid("payload WAL curto"));
    }
    if payload[0] != WAL_VERSION {
        return Err(invalid("versão WAL desconhecida"));
    }
    let seq = u64::from_le_bytes(payload[1..9].try_into().unwrap());
    let device = i64::from_le_bytes(payload[9..17].try_into().unwrap());
    let ingest = i64::from_le_bytes(payload[17..25].try_into().unwrap());
    let nch = u16::from_le_bytes(payload[25..27].try_into().unwrap());
    let ns = u16::from_le_bytes(payload[27..29].try_into().unwrap());
    let expected = PAYLOAD_FIXED + nch as usize * ns as usize * 2;
    if payload.len() != expected {
        return Err(invalid("payload WAL com tamanho inconsistente"));
    }
    let mut data = Vec::with_capacity(nch as usize * ns as usize);
    for chunk in payload[PAYLOAD_FIXED..].chunks_exact(2) {
        data.push(i16::from_le_bytes([chunk[0], chunk[1]]));
    }
    Ok(Frame { seq, device_ts_ns: device, ingest_ts_ns: ingest, n_channels: nch, n_samples: ns, data })
}

/// Escritor do WAL com escrita **streaming** (zero alocação de payload por
/// frame: CRC incremental + `write_all` em pedaços) e group-commit
/// configurável — ADR-0008. `sync_every_frames = 1` ⇒ fsync por registro
/// (nenhum frame confirmado antes de durável); `0` ⇒ só no `sync()` explícito.
pub struct WalWriter {
    file: File,
    sync_every_frames: usize,
    since_sync: usize,
    pub bytes_written: u64,
}

impl WalWriter {
    pub fn create(path: impl AsRef<Path>) -> io::Result<Self> {
        Self::open(path, true)
    }

    pub fn open(path: impl AsRef<Path>, sync_each: bool) -> io::Result<Self> {
        Self::open_group_commit(path, if sync_each { 1 } else { 0 })
    }

    pub fn open_group_commit(path: impl AsRef<Path>, sync_every_frames: usize) -> io::Result<Self> {
        let path = path.as_ref();
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let existed = path.exists();
        let file = OpenOptions::new().create(true).append(true).open(path)?;
        if !existed {
            // durabilidade do nome do arquivo no diretório (best-effort)
            if let Some(parent) = path.parent() {
                if let Ok(dir) = File::open(parent) {
                    let _ = dir.sync_all();
                }
            }
        }
        Ok(Self { file, sync_every_frames, since_sync: 0, bytes_written: 0 })
    }

    pub fn append(&mut self, frame: &Frame) -> io::Result<()> {
        // Streaming: CRC incremental sem materializar o payload (ADR-0008).
        let payload_len = PAYLOAD_FIXED + frame.data.len() * 2;
        let mut hasher = crc32fast::Hasher::new();
        let mut fixed = Vec::with_capacity(PAYLOAD_FIXED);
        fixed.push(WAL_VERSION);
        fixed.extend_from_slice(&frame.seq.to_le_bytes());
        fixed.extend_from_slice(&frame.device_ts_ns.to_le_bytes());
        fixed.extend_from_slice(&frame.ingest_ts_ns.to_le_bytes());
        fixed.extend_from_slice(&frame.n_channels.to_le_bytes());
        fixed.extend_from_slice(&frame.n_samples.to_le_bytes());
        hasher.update(&fixed);
        // CRC em blocos de 8 KiB (bulk update, não por amostra)
        {
            let mut block = Vec::with_capacity(8192);
            for &v in &frame.data {
                block.extend_from_slice(&v.to_le_bytes());
                if block.len() >= 8192 {
                    hasher.update(&block);
                    block.clear();
                }
            }
            if !block.is_empty() {
                hasher.update(&block);
            }
        }
        let mut header = Vec::with_capacity(HEADER_LEN);
        header.extend_from_slice(&WAL_MAGIC.to_le_bytes());
        header.extend_from_slice(&(payload_len as u32).to_le_bytes());
        header.extend_from_slice(&hasher.finalize().to_le_bytes());
        self.file.write_all(&header)?;
        self.file.write_all(&fixed)?;
        // amostras em blocos de 8 KiB (sem Vec do frame inteiro)
        let mut block = Vec::with_capacity(8192);
        for &v in &frame.data {
            block.extend_from_slice(&v.to_le_bytes());
            if block.len() >= 8192 {
                self.file.write_all(&block)?;
                block.clear();
            }
        }
        if !block.is_empty() {
            self.file.write_all(&block)?;
        }
        self.bytes_written += (HEADER_LEN + payload_len) as u64;
        self.since_sync += 1;
        if self.sync_every_frames > 0 && self.since_sync >= self.sync_every_frames {
            self.file.sync_all()?;
            self.since_sync = 0;
        }
        Ok(())
    }

    pub fn sync(&mut self) -> io::Result<()> {
        self.file.sync_all()
    }
}

/// Escritor WAL sobre io_uring (feature `io-uring`, Linux): write + datasync
/// submetidos em lote por append. Fallback transparente p/ `WalWriter` std
/// quando o kernel/ambiente não suporta io_uring (`open` retorna ao std).
#[cfg(feature = "io-uring")]
pub struct UringWalWriter {
    ring: io_uring::IoUring,
    file: std::fs::File,
    sync_each: bool,
    pub bytes_written: u64,
}

#[cfg(feature = "io-uring")]
impl UringWalWriter {
    pub fn open(path: impl AsRef<Path>, sync_each: bool) -> io::Result<Self> {
        let path = path.as_ref();
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let file = OpenOptions::new().create(true).append(true).open(path)?;
        let ring = io_uring::IoUring::new(64)?;
        Ok(Self { ring, file, sync_each, bytes_written: 0 })
    }

    pub fn append(&mut self, frame: &Frame) -> io::Result<()> {
        use std::os::unix::io::AsRawFd as _;
        // registro completo em buffer (lifetime local até completar as CQEs)
        let payload = encode_payload(frame);
        let mut record = Vec::with_capacity(HEADER_LEN + payload.len());
        record.extend_from_slice(&WAL_MAGIC.to_le_bytes());
        record.extend_from_slice(&(payload.len() as u32).to_le_bytes());
        record.extend_from_slice(&crc32(&payload).to_le_bytes());
        record.extend_from_slice(&payload);
        {
            use io_uring::{opcode, types};
            let write_e = opcode::Write::new(types::Fd(self.file.as_raw_fd()), record.as_ptr(), record.len() as u32).build().user_data(1);
            unsafe { self.ring.submission().push(&write_e) }
                .map_err(|e| io::Error::new(io::ErrorKind::Other, format!("io_uring push write: {e}")))?;
            if self.sync_each {
                let sync_e = opcode::Fsync::new(io_uring::types::Fd(self.file.as_raw_fd())).flags(io_uring::types::FsyncFlags::DATASYNC).build().user_data(2);
                unsafe { self.ring.submission().push(&sync_e) }
                    .map_err(|e| io::Error::new(io::ErrorKind::Other, format!("io_uring push fsync: {e}")))?;
            }
            self.ring.submit_and_wait(if self.sync_each { 2 } else { 1 })
                .map_err(|e| io::Error::new(io::ErrorKind::Other, format!("io_uring submit: {e}")))?;
            while let Some(cqe) = self.ring.completion().next() {
                if cqe.result() < 0 {
                    return Err(io::Error::from_raw_os_error(-cqe.result()));
                }
            }
        }
        self.bytes_written += record.len() as u64;
        Ok(())
    }

    pub fn sync(&mut self) -> io::Result<()> {
        use std::os::unix::io::AsRawFd as _;
        use io_uring::opcode;
        let sync_e = opcode::Fsync::new(io_uring::types::Fd(self.file.as_raw_fd())).flags(io_uring::types::FsyncFlags::DATASYNC).build().user_data(3);
        unsafe { self.ring.submission().push(&sync_e) }
            .map_err(|e| io::Error::new(io::ErrorKind::Other, format!("io_uring push fsync: {e}")))?;
        self.ring.submit_and_wait(1)
            .map_err(|e| io::Error::new(io::ErrorKind::Other, format!("io_uring submit: {e}")))?;
        while let Some(cqe) = self.ring.completion().next() {
            if cqe.result() < 0 {
                return Err(io::Error::from_raw_os_error(-cqe.result()));
            }
        }
        Ok(())
    }
}

/// Backend de WAL selecionável (std sempre; uring quando pedido+disponível).
pub enum AnyWalWriter {
    Std(WalWriter),
    #[cfg(feature = "io-uring")]
    Uring(UringWalWriter),
}

impl AnyWalWriter {
    pub fn open(path: impl AsRef<Path>, sync_every_frames: usize, use_uring: bool) -> io::Result<Self> {
        #[cfg(feature = "io-uring")]
        if use_uring {
            match UringWalWriter::open(&path, sync_every_frames > 0) {
                Ok(w) => return Ok(Self::Uring(w)),
                Err(e) => eprintln!("io_uring indisponível ({e}), usando std"),
            }
        }
        #[cfg(not(feature = "io-uring"))]
        let _ = use_uring;
        Ok(Self::Std(WalWriter::open_group_commit(path, sync_every_frames)?))
    }

    pub fn append(&mut self, frame: &Frame) -> io::Result<()> {
        match self {
            Self::Std(w) => w.append(frame),
            #[cfg(feature = "io-uring")]
            Self::Uring(w) => w.append(frame),
        }
    }

    pub fn sync(&mut self) -> io::Result<()> {
        match self {
            Self::Std(w) => w.sync(),
            #[cfg(feature = "io-uring")]
            Self::Uring(w) => w.sync(),
        }
    }

    pub fn bytes_written(&self) -> u64 {
        match self {
            Self::Std(w) => w.bytes_written,
            #[cfg(feature = "io-uring")]
            Self::Uring(w) => w.bytes_written,
        }
    }
}

#[derive(Debug, Default)]
pub struct WalScan {
    pub frames: Vec<Frame>,
    /// Offset do fim do último registro válido (para truncar a cauda corrupta).
    pub valid_bytes: u64,
    pub total_bytes: u64,
    pub corrupt_tail: bool,
}

/// Lê o WAL inteiro. Para no primeiro registro inválido (CRC, truncamento ou
/// magic), marcando `corrupt_tail`: tudo antes disso é conjunto confirmado.
pub fn read_wal(path: impl AsRef<Path>) -> io::Result<WalScan> {
    let mut file = File::open(path.as_ref())?;
    let total = file.metadata()?.len();
    let mut scan = WalScan { total_bytes: total, ..Default::default() };
    let mut offset: u64 = 0;
    loop {
        if offset == total {
            break;
        }
        if total - offset < HEADER_LEN as u64 {
            scan.corrupt_tail = true;
            break;
        }
        file.seek(SeekFrom::Start(offset))?;
        let mut header = [0u8; HEADER_LEN];
        file.read_exact(&mut header)?;
        let magic = u32::from_le_bytes(header[0..4].try_into().unwrap());
        let len = u32::from_le_bytes(header[4..8].try_into().unwrap()) as usize;
        let crc = u32::from_le_bytes(header[8..12].try_into().unwrap());
        if magic != WAL_MAGIC || (offset as usize + HEADER_LEN + len) as u64 > total {
            scan.corrupt_tail = true;
            break;
        }
        let mut payload = vec![0u8; len];
        if file.read_exact(&mut payload).is_err() {
            scan.corrupt_tail = true;
            break;
        }
        if crc32(&payload) != crc {
            scan.corrupt_tail = true;
            break;
        }
        match decode_payload(&payload) {
            Ok(frame) => {
                scan.frames.push(frame);
                offset += (HEADER_LEN + len) as u64;
                scan.valid_bytes = offset;
            }
            Err(_) => {
                scan.corrupt_tail = true;
                break;
            }
        }
    }
    Ok(scan)
}

/// Trunca a cauda corrupta do WAL no último registro válido.
/// Retorna quantos bytes foram removidos (0 = arquivo íntegro).
pub fn recover_wal(path: impl AsRef<Path>) -> io::Result<u64> {
    let path = path.as_ref();
    let scan = read_wal(path)?;
    if !scan.corrupt_tail && scan.valid_bytes == scan.total_bytes {
        return Ok(0);
    }
    let removed = scan.total_bytes - scan.valid_bytes;
    let file = OpenOptions::new().write(true).open(path)?;
    file.set_len(scan.valid_bytes)?;
    file.sync_all()?;
    Ok(removed)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tmp(name: &str) -> std::path::PathBuf {
        let p = std::env::temp_dir().join(format!("nsdb_wal_{}_{}.wal", std::process::id(), name));
        let _ = std::fs::remove_file(&p);
        p
    }

    fn frame(seq: u64) -> Frame {
        Frame::new(seq, seq as i64 * 1000, seq as i64 * 1000 + 5, 2, 3,
                   vec![seq as i16, 2, 3, 4, 5, 6]).unwrap()
    }

    #[test]
    fn roundtrip_e_recupera_cauda_corrompida() {
        let path = tmp("roundtrip");
        {
            let mut w = WalWriter::create(&path).unwrap();
            for i in 0..3 {
                w.append(&frame(i)).unwrap();
            }
        }
        // simula crash: meia escrita no fim
        {
            let mut f = OpenOptions::new().append(true).open(&path).unwrap();
            f.write_all(&[0xDE, 0xAD, 0xBE]).unwrap();
        }
        let scan = read_wal(&path).unwrap();
        assert_eq!(scan.frames.len(), 3);
        assert!(scan.corrupt_tail);
        let removed = recover_wal(&path).unwrap();
        assert_eq!(removed, 3);
        let scan2 = read_wal(&path).unwrap();
        assert_eq!(scan2.frames.len(), 3);
        assert!(!scan2.corrupt_tail);
        let _ = std::fs::remove_file(&path);
    }

    #[cfg(feature = "io-uring")]
    #[test]
    fn uring_roundtrip() {
        let path = tmp("uring");
        let mut w = match UringWalWriter::open(&path, true) {
            Ok(w) => w,
            Err(e) => {
                eprintln!("io_uring indisponível neste ambiente: {e}");
                return;
            }
        };
        for i in 0..5u64 {
            w.append(&frame(i)).unwrap();
        }
        w.sync().unwrap();
        drop(w);
        let scan = read_wal(&path).unwrap();
        assert_eq!(scan.frames.len(), 5);
        assert!(!scan.corrupt_tail);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn detecta_crc_corrompido_no_meio() {
        let path = tmp("crc");
        {
            let mut w = WalWriter::create(&path).unwrap();
            w.append(&frame(0)).unwrap();
            w.append(&frame(1)).unwrap();
        }
        let mut bytes = std::fs::read(&path).unwrap();
        let last = bytes.len() - 1;
        bytes[last] ^= 0xFF;
        std::fs::write(&path, &bytes).unwrap();
        let scan = read_wal(&path).unwrap();
        assert_eq!(scan.frames.len(), 1, "2º registro deve ser descartado");
        let _ = std::fs::remove_file(&path);
    }
}
