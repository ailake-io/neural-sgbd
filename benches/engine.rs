//! Criterion: micro-benchmarks do motor (stats, delta, FFT, WAL roundtrip).
//! Rode com: cargo bench --bench engine

use criterion::{black_box, criterion_group, criterion_main, Criterion};
use neuralsgbd_core::Frame;
use neuralsgbd_dsp::{bandpower, channel_stats, synthetic_channel};
use neuralsgbd_storage::{delta_decode, delta_encode, read_wal, WalWriter};

fn bench_stats(c: &mut Criterion) {
    let sig = synthetic_channel(4000, 1000.0, 3, 8000.0, 42);
    c.bench_function("channel_stats_4000", |b| {
        b.iter(|| channel_stats(black_box(&sig), 1000.0))
    });
}

fn bench_delta(c: &mut Criterion) {
    let sig = synthetic_channel(1_000_000, 20000.0, 0, 8000.0, 1);
    c.bench_function("delta_encode_1M", |b| b.iter(|| delta_encode(black_box(&sig))));
    let deltas = delta_encode(&sig);
    c.bench_function("delta_decode_1M", |b| b.iter(|| delta_decode(black_box(&deltas))));
}

fn bench_bandpower(c: &mut Criterion) {
    let sig: Vec<f32> = synthetic_channel(8192, 1000.0, 2, 8000.0, 3)
        .iter().map(|&x| x as f32).collect();
    c.bench_function("bandpower_fft_8192", |b| {
        b.iter(|| bandpower(black_box(&sig), 1000.0, 8.0, 13.0))
    });
}

fn bench_wal(c: &mut Criterion) {
    let frame = Frame::new(0, 0, 5, 64, 256, vec![7i16; 64 * 256]).unwrap();
    let path = std::env::temp_dir().join("nsdb-bench.wal");
    c.bench_function("wal_append_64ch256_no_fsync", |b| {
        let mut w = WalWriter::open_group_commit(&path, 0).unwrap();
        b.iter(|| {
            w.append(black_box(&frame)).unwrap();
        });
        drop(w);
        let _ = std::fs::remove_file(&path);
    });
    // prepara arquivo p/ leitura
    {
        let mut w = WalWriter::open_group_commit(&path, 0).unwrap();
        for i in 0..100 {
            w.append(&Frame { seq: i, ..frame.clone() }).unwrap();
        }
    }
    c.bench_function("wal_read_100_frames", |b| {
        b.iter(|| read_wal(black_box(&path)).unwrap().frames.len())
    });
    let _ = std::fs::remove_file(&path);
}

criterion_group!(benches, bench_stats, bench_delta, bench_bandpower, bench_wal);
criterion_main!(benches);
