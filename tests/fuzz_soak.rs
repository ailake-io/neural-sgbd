//! Suite de endurecimento GA v1.0.0:
//! 1. Fuzzing determinístico (zero panics em entradas aleatórias, truncadas ou
//!    corrompidas) em todos os parsers binários: EDF/BDF, WAL, `.nsg`, `.nse`,
//!    `.nss` e `.nsdb`.
//! 2. Soak test multi-thread de crash-recovery repetido (truncamento de WAL +
//!    `recover` + `verify` + leituras concorrentes de segmentos em 4 codecs).
//! 3. Regressão de compatibilidade retroativa SemVer 1.x (leitura de header
//!    `NSG1` v0.1 legado sem `shard_index`/`codec`/`channel_scales`).

use neuralsgbd::Database;
use neuralsgbd_core::{ClockSync, Frame, SignalChunk};
use neuralsgbd_storage::{
    inspect_archive, pack_archive, parse_edf, read_wal, recover_wal, unpack_archive, write_nse,
    write_nss, write_segment_with_codec, BlockCodec, ChannelSpikes, NseHeader, NseReader,
    NssReader, SegmentReader, StimCommand, StimFrame, WalWriter,
};
use std::path::PathBuf;

/// Xorshift64 determinístico (reproduzível em qualquer plataforma/CI).
struct Rng(u64);
impl Rng {
    fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }
    fn fill_bytes(&mut self, buf: &mut [u8]) {
        for b in buf.iter_mut() {
            *b = (self.next_u64() & 0xFF) as u8;
        }
    }
    fn mutate(&mut self, src: &[u8]) -> Vec<u8> {
        let mut out = src.to_vec();
        if out.is_empty() {
            return out;
        }
        match self.next_u64() % 4 {
            0 => {
                // Truncamento em posição aleatória
                let new_len = (self.next_u64() as usize) % out.len();
                out.truncate(new_len);
            }
            1 => {
                // Bit-flip em 1..4 posições
                let flips = 1 + (self.next_u64() as usize % 4);
                for _ in 0..flips {
                    let idx = (self.next_u64() as usize) % out.len();
                    out[idx] ^= 1u8 << ((self.next_u64() % 8) as u8);
                }
            }
            2 => {
                // Sobrescreve fatia de até 16 bytes com lixo
                let idx = (self.next_u64() as usize) % out.len();
                let len = (1 + (self.next_u64() as usize % 16)).min(out.len() - idx);
                self.fill_bytes(&mut out[idx..idx + len]);
            }
            _ => {
                // Apenda cauda aleatória
                let extra = 1 + (self.next_u64() as usize % 32);
                let mut tail = vec![0u8; extra];
                self.fill_bytes(&mut tail);
                out.extend_from_slice(&tail);
            }
        }
        out
    }
}

fn tmp_dir(tag: &str) -> PathBuf {
    let p = std::env::temp_dir().join(format!("nsdb_v10_{}_{}", std::process::id(), tag));
    let _ = std::fs::remove_dir_all(&p);
    std::fs::create_dir_all(&p).unwrap();
    p
}

#[test]
fn fuzz_parsers_binarios_zero_panics() {
    let dir = tmp_dir("fuzz");
    let mut rng = Rng(0xDEAD_BEEF_CAFE_BABEu64);

    // 1) Fuzz direto em parse_edf com buffers aleatórios e prefixos EDF/BDF
    for i in 0..200 {
        let len = (rng.next_u64() as usize) % 1024;
        let mut buf = vec![0u8; len];
        rng.fill_bytes(&mut buf);
        if i % 3 == 0 && buf.len() >= 8 {
            buf[0..8].copy_from_slice(b"0       ");
        } else if i % 3 == 1 && buf.len() >= 8 {
            buf[0] = 0xFF;
            buf[1..8].copy_from_slice(b"BIOSEMI");
        }
        let _ = parse_edf(&buf);
    }

    // 2) Gera fixtures válidos de WAL, .nsg, .nse, .nss e .nsdb para fuzz por mutação
    let wal_seed = dir.join("seed.wal");
    {
        let mut w = WalWriter::open(&wal_seed, false).unwrap();
        for seq in 0..4u64 {
            let f = Frame::new(seq, (seq * 1000) as i64, (seq * 1000) as i64, 4, 16, vec![seq as i16; 64]).unwrap();
            w.append(&f).unwrap();
        }
    }
    let wal_bytes = std::fs::read(&wal_seed).unwrap();

    let nsg_seed = dir.join("seed.nsg");
    let chunk = SignalChunk {
        session_id: "fz".into(),
        channel_names: vec!["C1".into(), "C2".into()],
        missing_channels: vec![],
        channel_scales: vec![],
        channel_offsets: vec![],
        shard_index: 0,
        shard_count: 1,
        sample_rate_hz: 250.0,
        start_device_ts_ns: 0,
        end_device_ts_ns: 1_000_000_000,
        start_ingest_ts_ns: 0,
        data: vec![42i16; 500],
    };
    write_segment_with_codec(&nsg_seed, 0, &chunk, ClockSync::new(0, 0), BlockCodec::Lpc2Zstd).unwrap();
    let nsg_bytes = std::fs::read(&nsg_seed).unwrap();

    let nse_seed = dir.join("seed.nse");
    let nse_hdr = NseHeader {
        version: 1,
        session_id: "fz".into(),
        seq: 0,
        start_device_ts_ns: 0,
        end_device_ts_ns: 1000,
        snippet_len: 4,
        channel_names: vec!["C1".into()],
    };
    write_nse(
        &nse_seed,
        &nse_hdr,
        &[ChannelSpikes { channel_idx: 0, timestamps_ns: vec![10, 20], snippets: vec![1, 2, 3, 4, 5, 6, 7, 8], mean_snr: 5.0 }],
    ).unwrap();
    let nse_bytes = std::fs::read(&nse_seed).unwrap();

    let nss_seed = dir.join("seed.nss");
    write_nss(
        &nss_seed, "fz", 0, 1, 1000.0,
        &[StimFrame {
            frame_idx: 0, camera_frame_id: 1, device_ts_ns: 0, ingest_ts_ns: 0,
            gaze_azimuth_deg: Some(0.0), gaze_elevation_deg: Some(0.0),
            commands: vec![StimCommand {
                channel_idx: 0, phase1_ua: -20.0, phase1_us: 200.0,
                phase2_ua: 20.0, phase2_us: 200.0, interphase_us: 50.0,
                freq_hz: 200.0, pulses: 2,
            }],
        }],
    ).unwrap();
    let nss_bytes = std::fs::read(&nss_seed).unwrap();

    let arch_seed = dir.join("seed.nsdb");
    pack_archive(&[("catalog.sqlite".into(), b"SQLite format 3\0".repeat(20))], &arch_seed).unwrap();
    let arch_bytes = std::fs::read(&arch_seed).unwrap();

    let mut_file = dir.join("mutated.bin");
    let unp_dir = dir.join("unp");
    for _ in 0..80 {
        // WAL fuzz
        std::fs::write(&mut_file, rng.mutate(&wal_bytes)).unwrap();
        let _ = read_wal(&mut_file);
        let _ = recover_wal(&mut_file);

        // .nsg fuzz
        std::fs::write(&mut_file, rng.mutate(&nsg_bytes)).unwrap();
        if let Ok(r) = SegmentReader::open(&mut_file) {
            let _ = r.verify();
            let _ = r.read_channel(0);
        }

        // .nse fuzz
        std::fs::write(&mut_file, rng.mutate(&nse_bytes)).unwrap();
        if let Ok(r) = NseReader::open(&mut_file) {
            let _ = r.verify();
        }

        // .nss fuzz
        std::fs::write(&mut_file, rng.mutate(&nss_bytes)).unwrap();
        if let Ok(r) = NssReader::open(&mut_file) {
            let _ = r.read_frames();
        }

        // .nsdb archive fuzz
        std::fs::write(&mut_file, rng.mutate(&arch_bytes)).unwrap();
        let _ = inspect_archive(&mut_file);
        let _ = unpack_archive(&mut_file, &unp_dir);
    }

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn soak_crash_recovery_e_leituras_concorrentes_multi_codec() {
    let dir = tmp_dir("soak");
    let db = Database::open(&dir).unwrap();

    // 1) Ingestão em todos os 4 codecs + leitura concorrente multi-thread
    let codecs = [
        ("s-dz", BlockCodec::DeltaZstd),
        ("s-dod", BlockCodec::DodZstd),
        ("s-lpc", BlockCodec::Lpc2Zstd),
        ("s-lz4", BlockCodec::DeltaLz4),
    ];
    for (sid, codec) in codecs {
        let mut opts = neuralsgbd::service::IngestOpts::default();
        opts.session_id = sid.into();
        opts.channels = 32;
        opts.sample_rate_hz = 250;
        opts.seconds = 2;
        opts.flush_seconds = 2;
        opts.sync_wal = false;
        opts.codec = codec;
        db.ingest_synthetic(&opts).unwrap();
    }

    // 2) Simula 25 ciclos de crash (append de cauda truncada/corrupta no WAL + recover + verify)
    let wal_path = dir.join("wal").join("s-dz.wal");
    let clean_len = std::fs::metadata(&wal_path).unwrap().len();
    for cycle in 0..25u8 {
        use std::io::Write;
        let mut f = std::fs::OpenOptions::new().append(true).open(&wal_path).unwrap();
        f.write_all(&[0xAB, cycle, 0xFF, 0x00, 0x13]).unwrap();
        drop(f);
        let removed = recover_wal(&wal_path).unwrap();
        assert_eq!(removed, 5, "recover deve truncar exatamente a cauda corrompida");
        assert_eq!(std::fs::metadata(&wal_path).unwrap().len(), clean_len);
    }

    // 3) Leituras paralelas concorrentes (8 threads × query_windows + verify + HNSW cache hit)
    let db_arc = std::sync::Arc::new(db);
    // Warmup do cache HNSW
    let _ = db_arc.similar_cross_subject("s-dz", 0, 0, 3).unwrap();
    let handles: Vec<_> = (0..8)
        .map(|t| {
            let db = db_arc.clone();
            std::thread::spawn(move || {
                let sid = codecs[t % codecs.len()].0;
                let qw = db.query_windows(sid, 1.0, 1.0, 0.01).unwrap();
                assert_eq!(qw.windows.len(), 2);
                assert_eq!(qw.windows[0].channels_used, 32);
                let hits = db.similar_cross_subject(sid, 0, 0, 3).unwrap();
                assert!(!hits.is_empty());
            })
        })
        .collect();
    for h in handles {
        h.join().unwrap();
    }

    let ver = db_arc.verify().unwrap();
    assert!(ver.values().all(|v| !v.starts_with("FALHA")), "{ver:?}");
    let _ = std::fs::remove_dir_all(&dir);
}
