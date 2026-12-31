//! Container portátil em arquivo único `.nsdb` (`NSDB1`).
//!
//! Empacota um banco completo (`catalog.sqlite`, `wal/`, `segments/*.nsg|.nse|.nss`,
//! `indices/`) em um único arquivo com integridade CRC32 por entrada e compressão
//! Zstd adaptativa (arquivos já comprimidos como `.nsg`/`.nse`/`.nss` ficam em
//! modo `raw` quando Zstd não reduz tamanho).

use serde::{Deserialize, Serialize};
use std::fs::File;
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::Path;

pub const ARCHIVE_MAGIC: &[u8; 5] = b"NSDB1";
pub const ARCHIVE_VERSION: u32 = 1;
const CODEC_RAW: u8 = 0;
const CODEC_ZSTD: u8 = 1;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ArchiveEntryMeta {
    pub rel_path: String,
    pub raw_len: u64,
    pub stored_len: u64,
    pub codec: String,
    pub crc32: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ArchiveReport {
    pub path: String,
    pub files: usize,
    pub bytes_raw: u64,
    pub bytes_archive: u64,
    pub entries: Vec<ArchiveEntryMeta>,
}

fn crc32(bytes: &[u8]) -> u32 {
    let mut h = crc32fast::Hasher::new();
    h.update(bytes);
    h.finalize()
}

fn io_err(msg: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg.into())
}

fn validate_rel_path(rel: &str) -> io::Result<()> {
    if rel.is_empty() || rel.starts_with('/') || rel.starts_with('\\') || rel.contains('\\') {
        return Err(io_err(format!("caminho inválido no arquivo .nsdb: {rel:?}")));
    }
    for comp in Path::new(rel).components() {
        match comp {
            std::path::Component::Normal(_) => {}
            _ => return Err(io_err(format!("path traversal bloqueado no .nsdb: {rel:?}"))),
        }
    }
    Ok(())
}

/// Escreve um container `.nsdb` contendo `(caminho_relativo, bytes)` com CRC32.
pub fn pack_archive(entries: &[(String, Vec<u8>)], out_path: impl AsRef<Path>) -> io::Result<ArchiveReport> {
    let out_path = out_path.as_ref();
    if let Some(parent) = out_path.parent() {
        if !parent.as_os_str().is_empty() {
            std::fs::create_dir_all(parent)?;
        }
    }
    let tmp = out_path.with_extension("nsdb.tmp");
    let mut f = File::create(&tmp)?;
    f.write_all(ARCHIVE_MAGIC)?;
    f.write_all(&ARCHIVE_VERSION.to_le_bytes())?;
    f.write_all(&(entries.len() as u32).to_le_bytes())?;

    let mut metas = Vec::with_capacity(entries.len());
    let mut total_raw = 0u64;

    for (rel, data) in entries {
        validate_rel_path(rel)?;
        let raw_len = data.len() as u64;
        total_raw += raw_len;
        let checksum = crc32(data);
        let already_compressed = rel.ends_with(".nsg") || rel.ends_with(".nse") || rel.ends_with(".nss");
        let (codec, payload): (u8, Vec<u8>) = if already_compressed || data.len() < 128 {
            (CODEC_RAW, data.clone())
        } else {
            let comp = zstd::bulk::compress(data, 3)
                .map_err(|e| io::Error::new(io::ErrorKind::Other, e))?;
            if comp.len() < data.len() {
                (CODEC_ZSTD, comp)
            } else {
                (CODEC_RAW, data.clone())
            }
        };
        let rel_bytes = rel.as_bytes();
        f.write_all(&(rel_bytes.len() as u32).to_le_bytes())?;
        f.write_all(rel_bytes)?;
        f.write_all(&[codec])?;
        f.write_all(&raw_len.to_le_bytes())?;
        f.write_all(&checksum.to_le_bytes())?;
        f.write_all(&(payload.len() as u64).to_le_bytes())?;
        f.write_all(&payload)?;

        metas.push(ArchiveEntryMeta {
            rel_path: rel.clone(),
            raw_len,
            stored_len: payload.len() as u64,
            codec: if codec == CODEC_ZSTD { "zstd".into() } else { "raw".into() },
            crc32: checksum,
        });
    }
    f.sync_all()?;
    let bytes_archive = f.metadata()?.len();
    drop(f);
    std::fs::rename(&tmp, out_path)?;
    Ok(ArchiveReport {
        path: out_path.display().to_string(),
        files: metas.len(),
        bytes_raw: total_raw,
        bytes_archive,
        entries: metas,
    })
}

fn read_header(f: &mut File) -> io::Result<u32> {
    let mut magic = [0u8; 5];
    f.read_exact(&mut magic)?;
    if &magic != ARCHIVE_MAGIC {
        return Err(io_err("arquivo não é um container .nsdb válido (magic != NSDB1)"));
    }
    let mut b4 = [0u8; 4];
    f.read_exact(&mut b4)?;
    let ver = u32::from_le_bytes(b4);
    if ver != ARCHIVE_VERSION {
        return Err(io_err(format!("versão .nsdb não suportada: {ver}")));
    }
    f.read_exact(&mut b4)?;
    Ok(u32::from_le_bytes(b4))
}

/// Inspeciona metadados de um container `.nsdb` sem extrair payloads.
pub fn inspect_archive(archive_path: impl AsRef<Path>) -> io::Result<ArchiveReport> {
    let archive_path = archive_path.as_ref();
    let mut f = File::open(archive_path)?;
    let bytes_archive = f.metadata()?.len();
    let count = read_header(&mut f)?;
    if count > 100_000 {
        return Err(io_err(format!("contagem de entradas inválida no .nsdb: {count}")));
    }
    let mut entries = Vec::with_capacity((count as usize).min(1024));
    let mut bytes_raw = 0u64;
    for _ in 0..count {
        let mut b4 = [0u8; 4];
        let mut b8 = [0u8; 8];
        let mut codec = [0u8; 1];
        f.read_exact(&mut b4)?;
        let plen = u32::from_le_bytes(b4) as usize;
        if plen > 4096 {
            return Err(io_err("nome de entrada muito longo no .nsdb"));
        }
        let mut pbuf = vec![0u8; plen];
        f.read_exact(&mut pbuf)?;
        let rel_path = String::from_utf8(pbuf).map_err(|e| io_err(e.to_string()))?;
        validate_rel_path(&rel_path)?;
        f.read_exact(&mut codec)?;
        f.read_exact(&mut b8)?;
        let raw_len = u64::from_le_bytes(b8);
        f.read_exact(&mut b4)?;
        let checksum = u32::from_le_bytes(b4);
        f.read_exact(&mut b8)?;
        let stored_len = u64::from_le_bytes(b8);
        let pos = f.stream_position()?;
        if stored_len > bytes_archive.saturating_sub(pos) {
            return Err(io_err(format!("tamanho armazenado inválido ({stored_len} B) em {rel_path}")));
        }
        f.seek(SeekFrom::Current(stored_len as i64))?;
        bytes_raw += raw_len;
        entries.push(ArchiveEntryMeta {
            rel_path,
            raw_len,
            stored_len,
            codec: if codec[0] == CODEC_ZSTD { "zstd".into() } else { "raw".into() },
            crc32: checksum,
        });
    }
    Ok(ArchiveReport {
        path: archive_path.display().to_string(),
        files: entries.len(),
        bytes_raw,
        bytes_archive,
        entries,
    })
}

/// Extrai um container `.nsdb` para `dest_dir`, validando CRC32 e bloqueando path traversal.
pub fn unpack_archive(archive_path: impl AsRef<Path>, dest_dir: impl AsRef<Path>) -> io::Result<ArchiveReport> {
    let archive_path = archive_path.as_ref();
    let dest_dir = dest_dir.as_ref();
    std::fs::create_dir_all(dest_dir)?;
    let mut f = File::open(archive_path)?;
    let bytes_archive = f.metadata()?.len();
    let count = read_header(&mut f)?;
    if count > 100_000 {
        return Err(io_err(format!("contagem de entradas inválida no .nsdb: {count}")));
    }
    let mut entries = Vec::with_capacity((count as usize).min(1024));
    let mut bytes_raw = 0u64;

    for _ in 0..count {
        let mut b4 = [0u8; 4];
        let mut b8 = [0u8; 8];
        let mut codec = [0u8; 1];
        f.read_exact(&mut b4)?;
        let plen = u32::from_le_bytes(b4) as usize;
        if plen > 4096 {
            return Err(io_err("nome de entrada muito longo no .nsdb"));
        }
        let mut pbuf = vec![0u8; plen];
        f.read_exact(&mut pbuf)?;
        let rel_path = String::from_utf8(pbuf).map_err(|e| io_err(e.to_string()))?;
        validate_rel_path(&rel_path)?;
        f.read_exact(&mut codec)?;
        f.read_exact(&mut b8)?;
        let raw_len = u64::from_le_bytes(b8);
        f.read_exact(&mut b4)?;
        let expected_crc = u32::from_le_bytes(b4);
        f.read_exact(&mut b8)?;
        let stored_len = u64::from_le_bytes(b8);
        let pos = f.stream_position()?;
        if stored_len > bytes_archive.saturating_sub(pos) || raw_len > 2 * 1024 * 1024 * 1024 {
            return Err(io_err(format!("tamanho inválido ({stored_len}/{raw_len} B) em {rel_path}")));
        }
        let mut payload = vec![0u8; stored_len as usize];
        f.read_exact(&mut payload)?;

        let raw = match codec[0] {
            CODEC_RAW => payload,
            CODEC_ZSTD => zstd::bulk::decompress(&payload, (raw_len as usize).saturating_add(1024))
                .map_err(|e| io_err(format!("zstd em {rel_path}: {e}")))?,
            c => return Err(io_err(format!("codec desconhecido {c} em {rel_path}"))),
        };
        if raw.len() as u64 != raw_len {
            return Err(io_err(format!("tamanho divergente em {rel_path}")));
        }
        let actual_crc = crc32(&raw);
        if actual_crc != expected_crc {
            return Err(io_err(format!(
                "CRC32 corrompido em {rel_path}: esperado {expected_crc:#x}, obtido {actual_crc:#x}"
            )));
        }
        let out_file = dest_dir.join(&rel_path);
        if let Some(parent) = out_file.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let mut wf = File::create(&out_file)?;
        wf.write_all(&raw)?;
        wf.sync_all()?;
        bytes_raw += raw_len;
        entries.push(ArchiveEntryMeta {
            rel_path,
            raw_len,
            stored_len,
            codec: if codec[0] == CODEC_ZSTD { "zstd".into() } else { "raw".into() },
            crc32: expected_crc,
        });
    }

    Ok(ArchiveReport {
        path: archive_path.display().to_string(),
        files: entries.len(),
        bytes_raw,
        bytes_archive,
        entries,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pack_inspect_unpack_e_corrupcao() {
        let dir = std::env::temp_dir().join(format!("nsdb_arch_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let arch = dir.join("study.nsdb");

        let entries = vec![
            ("catalog.sqlite".into(), b"SQLite format 3\0".repeat(200)),
            ("segments/s1.nsg".into(), b"NSG1payload-compressed".to_vec()),
        ];
        let rep = pack_archive(&entries, &arch).unwrap();
        assert_eq!(rep.files, 2);
        assert!(rep.bytes_archive < rep.bytes_raw);

        let insp = inspect_archive(&arch).unwrap();
        assert_eq!(insp.files, 2);
        assert_eq!(insp.entries[0].codec, "zstd");
        assert_eq!(insp.entries[1].codec, "raw");

        let out = dir.join("restored");
        let unp = unpack_archive(&arch, &out).unwrap();
        assert_eq!(unp.files, 2);
        assert_eq!(std::fs::read(out.join("segments/s1.nsg")).unwrap(), b"NSG1payload-compressed");

        // Corrupção de 1 byte deve falhar no CRC32
        let mut bytes = std::fs::read(&arch).unwrap();
        let last = bytes.len() - 1;
        bytes[last] ^= 0xFF;
        let bad = dir.join("bad.nsdb");
        std::fs::write(&bad, bytes).unwrap();
        assert!(unpack_archive(&bad, dir.join("restored_bad")).is_err());

        // Path traversal deve ser bloqueado no pack
        assert!(pack_archive(&[("../evil".into(), b"x".to_vec())], dir.join("evil.nsdb")).is_err());
        let _ = std::fs::remove_dir_all(&dir);
    }
}
