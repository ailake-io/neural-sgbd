#!/usr/bin/env python3
"""Valida o importador EDF do Neural-SGBD contra uma leitura independente.

Compara, para a 1ª janela de 4s da sessão importada, o RMS médio por canal
calculado aqui (parser EDF mínimo em Python puro) com `mean_rms` de
`nsdb query-windows --json`.
"""
import json
import math
import struct
import subprocess
import sys


def first_window_rms(path, seconds=4):
    raw = open(path, "rb").read()
    ns = int(raw[252:256])
    spr = int(raw[256 + ns * (16 + 80 + 8 + 8 + 8 + 8 + 8 + 80):][:8])
    # campo samples/record: offset após labels+transducer+dim+4 campos 8B+prefilter
    off = 256 + ns * (16 + 80 + 8 + 8 + 8 + 8 + 8 + 80)
    spr_list = [int(raw[off + i * 8:off + (i + 1) * 8]) for i in range(ns)]
    labels = [raw[256 + i * 16:256 + (i + 1) * 16].decode().strip() for i in range(ns)]
    signal = [i for i, l in enumerate(labels) if l != "EDF Annotations"]
    hb = int(raw[184:192])
    n_take = int(seconds)  # registros de 1s (eegmmidb)
    per_channel = [[] for _ in signal]
    pos = hb
    rec_bytes = sum(spr_list) * 2
    for _rec in range(n_take):
        p = pos
        for ch in range(ns):
            cnt = spr_list[ch]
            if ch in signal:
                vals = struct.unpack(f"<{cnt}h", raw[p:p + cnt * 2])
                per_channel[signal.index(ch)].extend(vals)
            p += cnt * 2
        pos += rec_bytes
    rms_list = []
    for vals in per_channel:
        mean = sum(vals) / len(vals)
        rms_list.append(math.sqrt(sum((v - mean) ** 2 for v in vals) / len(vals)))
    return sum(rms_list) / len(rms_list)


def main():
    db, session, edf = sys.argv[1], sys.argv[2], sys.argv[3]
    expected = first_window_rms(edf)
    out = subprocess.run(
        ["./target/release/nsdb", "--db", db, "query-windows", "--session", session,
         "--duration-s", "4", "--step-s", "4", "--json"],
        capture_output=True, text=True, check=True)
    got = json.loads(out.stdout)["windows"][0]["mean_rms"]
    ok = abs(got - expected) < 0.5
    print(f"RMS independente (Python): {expected:.2f} µV")
    print(f"RMS nsdb query-windows   : {got:.2f} µV")
    print("OK" if ok else "DIVERGÊNCIA!")
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
