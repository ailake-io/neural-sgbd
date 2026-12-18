#!/usr/bin/env python3
"""Simulador OpenBCI Cyton via PTY (porta serial virtual), sem hardware.

Cria um par PTY (master/slave). Lança `nsdb record --source openbci-serial:<slave>`
(build com --features serial) e escreve pacotes binários de 33 bytes no master
a 250 Hz — exatamente o protocolo do Cyton real (0xA0 … 0xC0, ADS1299 24 bits).

Uso:
  cargo build --release --features serial
  python3 scripts/sim_openbci_serial.py --seconds 5 --db /tmp/sim-serial.nsdb

Ao final, verifica o banco (verify) e imprime o resumo da gravação.
"""
import argparse
import math
import os
import pty
import subprocess
import sys
import time

UV_PER_COUNT = 4.5 / (8388607.0 * 24.0) * 1e6


def packet(sample_id, counts):
    pkt = bytearray([0xA0, sample_id & 0xFF])
    for v in counts:
        u = v & 0xFFFFFF
        pkt += bytes([(u >> 16) & 0xFF, (u >> 8) & 0xFF, u & 0xFF])
    pkt += b"\x00" * 6  # aux (acelerômetro) ignorado
    pkt.append(0xC0)
    assert len(pkt) == 33
    return bytes(pkt)


def main():
    ap = argparse.ArgumentParser(description="Simulador OpenBCI Cyton via PTY")
    ap.add_argument("--db", default="/tmp/sim-serial.nsdb")
    ap.add_argument("--session", default="sim-serial")
    ap.add_argument("--seconds", type=float, default=5.0)
    ap.add_argument("--rate", type=float, default=250.0)
    ap.add_argument("--bin", default="./target/release/nsdb")
    args = ap.parse_args()

    master, slave = pty.openpty()
    slave_name = os.ttyname(slave)
    print(f"PTY virtual: {slave_name}")

    proc = subprocess.Popen(
        [args.bin, "--db", args.db, "record",
         "--source", f"openbci-serial:{slave_name}",
         "--session", args.session, "--max-seconds", str(args.seconds)],
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    try:
        # o nsdb envia 'b' (begin) ao abrir; aguardar um instante
        time.sleep(0.3)
        total = int(args.rate * args.seconds)
        t0 = time.monotonic()
        for i in range(total):
            t = i / args.rate
            counts = []
            for c in range(8):
                uv = 50.0 * math.sin(2 * math.pi * (8.0 + c) * t)
                counts.append(round(uv / UV_PER_COUNT))
            os.write(master, packet(i, counts))
            # pacing realista
            due = t0 + i / args.rate
            dt = due - time.monotonic()
            if dt > 0:
                time.sleep(dt)
        out, _ = proc.communicate(timeout=30)
    finally:
        if proc.poll() is None:
            proc.kill()
    os.close(master)
    os.close(slave)

    import json
    try:
        report = json.loads(out)
        print(f"record: {report['frames']} frames, {report['samples_per_channel']} amostras, "
              f"{len(report['segments'])} segmento(s) ✔")
    except Exception:
        print(out[-500:])
        return 1
    v = subprocess.run([args.bin, "--db", args.db, "verify"], capture_output=True, text=True)
    print(v.stdout.strip())
    ok = report["samples_per_channel"] >= int(args.rate * args.seconds * 0.9)
    print("OK" if ok else "AMOSTRAS INSUFICIENTES")
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
