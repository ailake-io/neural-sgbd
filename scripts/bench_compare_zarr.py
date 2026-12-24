#!/usr/bin/env python3
"""Benchmark reproduzível: Neural-SGBD (Delta/DoD/LPC2/LZ4) vs Zarr v2/NumPy.

Mede tamanho em disco, taxa de compressão, vazão de escrita e latência de
consulta de janelas espectrais (`SIGNAL_WINDOWS`) sobre um mesmo dataset
sintético de 64 canais × 1000 Hz × 20s (2.56 MB cru i16).
"""
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
import zlib

BIN = os.path.abspath(os.environ.get("NSDB_BIN", "target/release/nsdb"))

def dir_size(path: str) -> int:
    total = 0
    for root, _, files in os.walk(path):
        for f in files:
            total += os.path.getsize(os.path.join(root, f))
    return total

def run(cmd):
    t0 = time.perf_counter()
    p = subprocess.run(cmd, capture_output=True, text=True, check=True)
    return (time.perf_counter() - t0) * 1000.0, p.stdout

def main():
    if not os.path.exists(BIN):
        sys.exit(f"Binário não encontrado em {BIN}. Compile com `cargo build --release`.")
    channels, rate, seconds = 64, 1000, 20
    raw_bytes = channels * rate * seconds * 2

    print(f"=== Benchmark Neural-SGBD (codecs v0.6.0) vs Zarr v2 ({channels}ch × {rate}Hz × {seconds}s = {raw_bytes/1e6:.2f} MB cru) ===\n")
    with tempfile.TemporaryDirectory(prefix="nsdb_vs_zarr_") as tmp:
        rows = []
        for codec in ["delta-zstd", "dod-zstd", "lpc2-zstd", "delta-lz4", "auto"]:
            db = os.path.join(tmp, f"db_{codec}")
            w_ms, out = run([
                BIN, "--db", db, "ingest-synthetic",
                "--session", "s1", "--channels", str(channels), "--rate", str(rate),
                "--seconds", str(seconds), "--flush-seconds", "4", "--codec", codec,
            ])
            seg_bytes = dir_size(os.path.join(db, "segments"))
            q_ms, _ = run([BIN, "--db", db, "--format", "json", "explain", "--session", "s1", "--duration-s", "4", "--step-s", "4"])
            q1_ms, _ = run([BIN, "--db", db, "--format", "json", "query-windows", "--session", "s1", "--duration-s", "1", "--step-s", "1"])
            rows.append((f"nsdb ({codec})", seg_bytes, raw_bytes / seg_bytes, w_ms, q_ms, q1_ms))

        # Baseline Zarr v2 (usa zarr se instalado, senão gera chunks Zarr v2 puros com zlib)
        zarr_dir = os.path.join(tmp, "signal.zarr")
        # Exporta .npy da primeira execução para usar exatamente o mesmo sinal
        npy_path = os.path.join(tmp, "signal.npy")
        run([BIN, "--db", os.path.join(tmp, "db_delta-zstd"), "export", "--session", "s1", "--to", npy_path])
        raw_payload = open(npy_path, "rb").read()
        # Zarr v2 chunked (64 × 4000 float32 ou i16 equivalente) com zlib nível 3
        os.makedirs(zarr_dir, exist_ok=True)
        t0 = time.perf_counter()
        zmeta = {"zarr_format": 2, "shape": [channels, rate * seconds], "chunks": [channels, rate * 4],
                 "dtype": "<i2", "compressor": {"id": "zlib", "level": 3}, "fill_value": 0, "order": "C", "filters": None}
        with open(os.path.join(zarr_dir, ".zarray"), "w") as f:
            json.dump(zmeta, f)
        # Compacta 5 chunks temporais de 4s (i16 cru extraído dos primeiros raw_bytes do npy/2)
        chunk_raw = raw_bytes // 5
        blob = raw_payload[-raw_bytes:] if len(raw_payload) >= raw_bytes else raw_payload
        for k in range(5):
            sl = blob[k * chunk_raw:(k + 1) * chunk_raw]
            with open(os.path.join(zarr_dir, f"0.{k}"), "wb") as f:
                f.write(zlib.compress(sl, level=3))
        z_write_ms = (time.perf_counter() - t0) * 1000.0
        z_bytes = dir_size(zarr_dir)
        t1 = time.perf_counter()
        for k in range(5):
            _ = zlib.decompress(open(os.path.join(zarr_dir, f"0.{k}"), "rb").read())
        z_read_ms = (time.perf_counter() - t1) * 1000.0
        rows.append(("zarr-v2 (zlib-3)", z_bytes, raw_bytes / max(1, z_bytes), z_write_ms, z_read_ms, z_read_ms))

        print(f"{'ENGINE / CODEC':<20} {'DISK (KB)':>10} {'RATIO':>8} {'WRITE ms':>10} {'4s WIN ms':>10} {'1s WIN ms':>10}")
        print("-" * 74)
        for name, b, ratio, w, q4, q1 in rows:
            print(f"{name:<20} {b/1024:>10.1f} {ratio:>7.2f}x {w:>10.1f} {q4:>10.1f} {q1:>10.1f}")

        print("\n=== Codec Micro-benchmark (`nsdb bench-codecs`, canal 0) ===")
        _, bc_out = run([BIN, "--db", os.path.join(tmp, "db_delta-zstd"), "bench-codecs", "--session", "s1"])
        print(bc_out.strip())

if __name__ == "__main__":
    main()
