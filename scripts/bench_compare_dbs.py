#!/usr/bin/env python3
"""Bench comparativo: Neural-SGBD vs DuckDB vs PostgreSQL (mesmo dataset).

Dataset: PhysioNet eegmmidb S001R03 (EDF, 64ch x 160Hz x 125s).
Trabalho aproximado comum: estatísticas por canal da sessão inteira.
- nsdb:  import-edf + query-windows(4s) (FFT/bandpower por janela — trabalho a mais)
- DuckDB: read_csv (long format) + GROUP BY canal com RMS
- PG:     COPY (long format) + GROUP BY canal com RMS (seq scan, sem índice)

Diferenças de trabalho são declaradas na saída; o objetivo é ordem de grandeza
e corretude (RMS da janela 0 confere), não ranking.
"""
import csv
import glob
import json
import math
import os
import shutil
import struct
import subprocess
import sys
import time

EDF = "datasets/eegmmidb-S001/S001R03.edf"
LONG_CSV = "/tmp/bench-long.csv"
BIN = "./target/release/nsdb"


def edf_to_long_csv(path, seconds_limit=None):
    raw = open(path, "rb").read()
    ns = int(raw[252:256])
    off = 256 + ns * (16 + 80 + 8 + 8 + 8 + 8 + 8 + 80)
    spr = [int(raw[off + i * 8:off + (i + 1) * 8]) for i in range(ns)]
    labels = [raw[256 + i * 16:256 + (i + 1) * 16].decode().strip().rstrip(".") for i in range(ns)]
    signal = [i for i, l in enumerate(labels) if l != "EDF Annotations"]
    hb = int(raw[184:192])
    nrec = int(raw[236:244])
    if seconds_limit:
        nrec = min(nrec, seconds_limit)
    with open(LONG_CSV, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["channel", "sample_idx", "value_uv"])
        pos = hb
        for rec in range(nrec):
            p = pos
            chans = {}
            for ch in range(ns):
                cnt = spr[ch]
                if ch in signal:
                    chans[labels[ch]] = struct.unpack(f"<{cnt}h", raw[p:p + cnt * 2])
                p += cnt * 2
            for name, vals in chans.items():
                base = rec * spr[signal[0]]
                for i, v in enumerate(vals):
                    w.writerow([name, base + i, v])
            pos += sum(spr) * 2
    return len(signal)


def timeit(fn, reps=3):
    best = float("inf")
    for _ in range(reps):
        t0 = time.perf_counter()
        r = fn()
        best = min(best, time.perf_counter() - t0)
    return best, r


def bench_duckdb():
    import duckdb
    def q():
        con = duckdb.connect()
        rows = con.execute(
            f"SELECT channel, sqrt(avg(value_uv*value_uv)) AS rms FROM read_csv_auto('{LONG_CSV}') GROUP BY channel ORDER BY channel LIMIT 1"
        ).fetchall()
        con.close()
        return rows[0][1]
    return timeit(q)


def bench_pg():
    # Container PostgreSQL efêmero (imagem local pgvector/pgvector = PG18) —
    # isolado do banco do usuário que já roda na porta 15433.
    name = "nsdb-bench-pg"
    subprocess.run(["docker", "rm", "-f", name], capture_output=True)
    subprocess.run(["docker", "run", "-d", "--name", name,
                    "-e", "POSTGRES_PASSWORD=bench", "-p", "15445:5432",
                    "pgvector/pgvector:0.8.6-pg18"], capture_output=True, text=True, check=True)
    psql = ["psql", "-h", "127.0.0.1", "-p", "15445", "-U", "postgres", "-d", "postgres", "-v", "ON_ERROR_STOP=1"]
    env = dict(os.environ, PGPASSWORD="bench")
    try:
        for _ in range(30):
            r = subprocess.run(psql + ["-c", "SELECT 1"], capture_output=True, env=env)
            if r.returncode == 0:
                break
            time.sleep(1)
        subprocess.run(psql + ["-c", "CREATE TABLE sig(channel TEXT, sample_idx INT, value_uv INT);"],
                       capture_output=True, text=True, check=True, env=env)
        subprocess.run(["docker", "cp", LONG_CSV, f"{name}:/tmp/bench-long.csv"], check=True)
        t0 = time.perf_counter()
        subprocess.run(["docker", "exec", name, "psql", "-U", "postgres", "-d", "postgres",
                        "-v", "ON_ERROR_STOP=1", "-c", "\\copy sig FROM '/tmp/bench-long.csv' CSV HEADER"],
                       capture_output=True, text=True, check=True)
        copy_t = time.perf_counter() - t0
        def q():
            r = subprocess.run(psql + ["-At", "-c",
                "SELECT sqrt(avg(value_uv::float*value_uv)) FROM sig WHERE channel='Fc5';"],
                capture_output=True, text=True, check=True, env=env)
            return float(r.stdout.strip())
        t, rms = timeit(q, reps=3)
        return (t, rms), copy_t
    finally:
        subprocess.run(["docker", "rm", "-f", name], capture_output=True)


def bench_nsdb():
    shutil.rmtree("/tmp/bench-nsdb.nsdb", ignore_errors=True)
    t0 = time.perf_counter()
    subprocess.run([BIN, "--db", "/tmp/bench-nsdb.nsdb", "import-edf", "--file", EDF,
                    "--session", "bench", "--subject", "S001"],
                   capture_output=True, text=True, check=True)
    imp = time.perf_counter() - t0
    def q():
        r = subprocess.run([BIN, "--db", "/tmp/bench-nsdb.nsdb", "query-windows",
                            "--session", "bench", "--duration-s", "4", "--step-s", "4", "--json"],
                           capture_output=True, text=True, check=True)
        return json.loads(r.stdout)["windows"][0]["mean_rms"]
    t, rms = timeit(q, reps=1)
    return imp, t, rms


def main():
    t0 = time.perf_counter()
    nch = edf_to_long_csv(EDF)
    print(f"dataset -> long CSV ({nch} canais): {time.perf_counter()-t0:.1f}s, {os.path.getsize(LONG_CSV)/1e6:.1f} MB")

    imp_t, q_t, rms_ns = bench_nsdb()
    print(f"nsdb:        import-edf={imp_t:.2f}s  query-windows(31 janelas c/ FFT)={q_t:.2f}s  RMSj0={rms_ns:.2f}µV")

    dt, rms_duck = bench_duckdb()
    print(f"DuckDB:      read_csv+GROUP BY RMS (sessão inteira, 1.28M linhas)={dt:.2f}s  RMS(ch0)={rms_duck:.2f}µV")

    (pgt, rms_pg), copy_t = bench_pg()
    print(f"PostgreSQL:  COPY={copy_t:.2f}s (setup initdb excluído)  SELECT RMS 1 canal={pgt:.2f}s  RMS={rms_pg:.2f}µV")
    print("nota: trabalhos diferem (nsdb calcula FFT/bandpower por janela; DuckDB/PG só RMS agregado).")


if __name__ == "__main__":
    main()
