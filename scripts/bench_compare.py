#!/usr/bin/env python3
"""Benchmark comparativo: leitura direta de EDF (Python) vs Neural-SGBD.

Mede, para o mesmo arquivo (S001R03, 2.5 MB, 64ch x 125s):
1. Python: parse EDF + RMS da 1ª janela de 4s (todos os canais) — leitura crua.
2. nsdb:   `query-windows --duration-s 4 --step-s 4` sobre o banco já importado
           (inclui startup do processo; pruning por zone map ativo).

Uso: python3 scripts/bench_compare.py <db> <sessao> <edf>
Pré-requisito: banco importado via `nsdb import-edf`.
"""
import json
import math
import struct
import subprocess
import sys
import time


def python_edf_window(path, seconds=4):
    raw = open(path, "rb").read()
    ns = int(raw[252:256])
    off = 256 + ns * (16 + 80 + 8 + 8 + 8 + 8 + 8 + 80)
    spr = [int(raw[off + i * 8:off + (i + 1) * 8]) for i in range(ns)]
    labels = [raw[256 + i * 16:256 + (i + 1) * 16].decode().strip() for i in range(ns)]
    signal = [i for i, l in enumerate(labels) if l != "EDF Annotations"]
    hb = int(raw[184:192])
    per_channel = [[] for _ in signal]
    pos = hb
    for _rec in range(seconds):
        p = pos
        for ch in range(ns):
            cnt = spr[ch]
            if ch in signal:
                per_channel[signal.index(ch)].extend(struct.unpack(f"<{cnt}h", raw[p:p + cnt * 2]))
            p += cnt * 2
        pos += sum(spr) * 2
    rms = []
    for vals in per_channel:
        mean = sum(vals) / len(vals)
        rms.append(math.sqrt(sum((v - mean) ** 2 for v in vals) / len(vals)))
    return sum(rms) / len(rms)


def main():
    db, session, edf = sys.argv[1], sys.argv[2], sys.argv[3]
    t0 = time.perf_counter()
    for _ in range(3):
        expected = python_edf_window(edf)
    t_py = (time.perf_counter() - t0) / 3 * 1000

    t0 = time.perf_counter()
    out = subprocess.run(
        ["./target/release/nsdb", "--db", db, "query-windows", "--session", session,
         "--duration-s", "4", "--step-s", "4", "--json"],
        capture_output=True, text=True, check=True)
    t_ns = (time.perf_counter() - t0) * 1000
    data = json.loads(out.stdout)
    got = data["windows"][0]["mean_rms"]
    n_win = len(data["windows"])

    print(f"{'métrica':28s} {'Python/EDF cru':>22s} {'nsdb query':>22s}")
    print(f"{'parse + RMS janela 0 (ms)':28s} {t_py:22.1f} {t_ns:21.1f}*")
    print(f"{'RMS janela 0 (µV)':28s} {expected:22.2f} {got:22.2f}")
    print(f"{'janelas de 4s retornadas':28s} {'—':>22s} {n_win:22d}")
    print(f"explain nsdb: {data['explain']}")
    print("* nsdb inclui startup do processo + leitura de TODOS os segmentos da sessão;")
    print("  Python mede só a 1ª janela. Comparação conservadora p/ o nsdb.")


if __name__ == "__main__":
    main()
