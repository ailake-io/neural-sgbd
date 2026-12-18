#!/usr/bin/env python3
"""Spike sorting SIMULADO com ground-truth.

Gera um traço 2 canais (M1-like) em 30 kHz com waveforms de spike sintéticas
injetadas em instantes conhecidos (2 unidades, amplitudes distintas), grava
via nsdb record (CSV), detecta spikes por limiar com refractory, registra
unidades+spikes no banco e compara com o ground-truth (precisão/recall,
erro temporal mediano).

Uso: python3 scripts/sim_spike_sorting.py
"""
import json
import math
import random
import shutil
import subprocess
import sys

BIN = "./target/release/nsdb"
DB = "/tmp/sim-spike.nsdb"
RATE = 30000
SECONDS = 6


def waveform(kind):
    # template biphasic-ish de 31 amostras (~1 ms)
    w = []
    for i in range(31):
        x = (i - 10) / 3.0
        v = (math.exp(-x * x) * -1.0 + 0.4 * math.exp(-((i - 18) / 4.0) ** 2))
        w.append(v * (120.0 if kind == 0 else 70.0))
    return w


def main():
    shutil.rmtree(DB, ignore_errors=True)
    rng = random.Random(7)
    n = RATE * SECONDS
    sig = [[rng.gauss(0, 8) for _ in range(n)] for _ in range(2)]
    truth = {0: [], 1: []}  # canal -> instantes (s) dos spikes injetados
    pos = 1000
    kinds_cycle = [0, 1, 0, 0, 1]
    k = 0
    while pos < n - 100:
        ch = k % 2
        amp_kind = kinds_cycle[k % len(kinds_cycle)]
        w = waveform(amp_kind)
        for j, v in enumerate(w):
            sig[ch][pos + j] += v
        truth[ch].append(pos / RATE)
        pos += rng.randint(RATE // 5, RATE // 3)  # ~200-300ms entre spikes
        k += 1

    with open("/tmp/spike-sim.csv", "w") as f:
        f.write("M1-01,M1-02\n")
        for i in range(n):
            f.write(f"{sig[0][i]:.1f},{sig[1][i]:.1f}\n")

    r = subprocess.run([BIN, "--db", DB, "record", "--source", "csv:/tmp/spike-sim.csv",
                        "--rate", str(RATE), "--session", "spike-sim",
                        "--subject", "monkey-c", "--protocol", "SPIKE_SORT_SIM"],
                       capture_output=True, text=True)
    rec = json.loads(r.stdout)
    print(f"gravado: {rec['samples_per_channel']} amostras @30kHz, {len(rec['segments'])} segmento(s)")

    # detector por limiar (negativo forte) + refractory 1.5ms — "sorter" simulado
    detected = {0: [], 1: []}
    for ch in range(2):
        last = -10**9
        for i, v in enumerate(sig[ch]):
            if v < -60 and i - last > RATE * 0.0015:
                detected[ch].append(i / RATE)
                last = i

    total_ok = True
    for ch in range(2):
        unit_out = subprocess.run(
            [BIN, "--db", DB, "unit-register", "--session", "spike-sim",
             "--channel", f"M1-0{ch+1}", "--area", "M1", "--quality", "0.85"],
            capture_output=True, text=True).stdout
        unit = unit_out.split()[1]
        subprocess.run([BIN, "--db", DB, "spike-add", "--unit", unit,
                        "--at-seconds", ",".join(f"{t:.6f}" for t in detected[ch])],
                       capture_output=True, text=True, check=True)
        listed = subprocess.run([BIN, "--db", DB, "spike-list", "--unit", unit,
                                 "--limit", "10000"], capture_output=True, text=True).stdout
        n_db = listed.count("device")
        # match com ground truth (tolerância 2ms)
        used = set()
        errs = []
        for td in detected[ch]:
            best = min(truth[ch], key=lambda tt: abs(tt - td), default=None)
            if best is not None and abs(best - td) < 0.002 and best not in used:
                used.add(best)
                errs.append(abs(best - td) * 1000)
        tp = len(used)
        prec = tp / max(len(detected[ch]), 1)
        rec_ = tp / max(len(truth[ch]), 1)
        med = sorted(errs)[len(errs) // 2] if errs else -1
        ok = prec > 0.9 and rec_ > 0.9 and n_db == len(detected[ch])
        total_ok &= ok
        print(f"canal {ch}: verdade={len(truth[ch])} detectados={len(detected[ch])} "
              f"tp={tp} precisão={prec:.2f} recall={rec_:.2f} erro_med={med:.3f}ms "
              f"registrados_no_banco={n_db} [{'PASS' if ok else 'FAIL'}]")

    v = subprocess.run([BIN, "--db", DB, "verify"], capture_output=True, text=True)
    print("verify:", "OK" if "FALHA" not in v.stdout else v.stdout)
    return 0 if total_ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
