#!/usr/bin/env python3
"""Bench vs TimescaleDB (Docker efêmero) no mesmo dataset EDF do bench_compare_dbs.

Tabela: hypertable por sample_idx (dimensão inteira, chunks de 10000 amostras).
Mede COPY + SELECT RMS por canal (seq scan sobre chunks) — sem índice secundário.
"""
import os
import subprocess
import sys
import time

sys.path.insert(0, "scripts")
from bench_compare_dbs import edf_to_long_csv, LONG_CSV  # noqa: E402

EDF = "datasets/eegmmidb-S001/S001R03.edf"
NAME = "nsdb-bench-ts"


def run(cmd, **kw):
    return subprocess.run(cmd, capture_output=True, text=True, **kw)


def main():
    if not os.path.exists(LONG_CSV):
        edf_to_long_csv(EDF)
    run(["docker", "rm", "-f", NAME])
    r = run(["docker", "run", "-d", "--name", NAME, "-e", "POSTGRES_PASSWORD=bench",
             "-p", "15446:5432", "timescale/timescaledb:latest-pg16"])
    if r.returncode != 0:
        print("docker run falhou:", r.stderr[-300:])
        return 1
    env = dict(os.environ, PGPASSWORD="bench")
    psql = ["psql", "-h", "127.0.0.1", "-p", "15446", "-U", "postgres", "-d", "postgres", "-v", "ON_ERROR_STOP=1"]
    try:
        for _ in range(60):
            if subprocess.run(psql + ["-c", "SELECT 1"], capture_output=True, env=env).returncode == 0:
                break
            time.sleep(1)
        setup = """
        CREATE EXTENSION IF NOT EXISTS timescaledb;
        CREATE TABLE sig(sample_idx INT, channel TEXT, value_uv INT);
        SELECT create_hypertable('sig', by_range('sample_idx', 10000));
        """
        rr = subprocess.run(psql + ["-c", setup], capture_output=True, text=True, env=env)
        if rr.returncode != 0:
            print("setup hypertable falhou:\n", rr.stderr[-600:])
            return 1
        subprocess.run(["docker", "cp", LONG_CSV, f"{NAME}:/tmp/bench-long.csv"], check=True)
        t0 = time.perf_counter()
        rr = subprocess.run(["docker", "exec", NAME, "psql", "-U", "postgres", "-d", "postgres",
                             "-v", "ON_ERROR_STOP=1", "-c", "\\copy sig(channel,sample_idx,value_uv) FROM '/tmp/bench-long.csv' CSV HEADER"],
                            capture_output=True, text=True)
        if rr.returncode != 0:
            print("COPY falhou:", rr.stderr[-400:])
            return 1
        copy_t = time.perf_counter() - t0
        def q():
            r = subprocess.run(psql + ["-At", "-c",
                "SELECT sqrt(avg(value_uv::float*value_uv)) FROM sig WHERE channel='Fc5';"],
                capture_output=True, text=True, check=True, env=env)
            return float(r.stdout.strip().splitlines()[-1])
        best = float("inf"); rms = None
        for _ in range(3):
            t0 = time.perf_counter(); rms = q(); best = min(best, time.perf_counter() - t0)
        chunks = subprocess.run(psql + ["-At", "-c", "SELECT count(*) FROM timescaledb_information.chunks WHERE hypertable_name='sig';"],
                                capture_output=True, text=True, env=env).stdout.strip()
        print(f"TimescaleDB: COPY={copy_t:.2f}s  SELECT RMS 1 canal={best:.2f}s  RMS={rms:.2f}µV  chunks={chunks}")
        print("(hypertable por sample_idx; sem índice por canal — seq scan nos chunks)")
        return 0
    finally:
        run(["docker", "rm", "-f", NAME])


if __name__ == "__main__":
    raise SystemExit(main())
