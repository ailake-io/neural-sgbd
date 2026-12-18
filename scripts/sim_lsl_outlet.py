#!/usr/bin/env python3
"""Outlet LSL sintético (simula equipamento que publica via LSL).

Publica um stream EEG sintético via Lab Streaming Layer e, opcionalmente,
grava-o em CSV com scripts/lsl_to_csv.py e importa no nsdb
(padrão: Intan RHX / g.tec / BrainProducts / MuseLSL).

Uso:
  pip install pylsl
  python3 scripts/sim_lsl_outlet.py --seconds 10                 # só publica
  python3 scripts/sim_lsl_outlet.py --seconds 10 --record-db /tmp/sim-lsl.nsdb
"""
import argparse
import math
import subprocess
import sys
import threading
import time


def main():
    ap = argparse.ArgumentParser(description="Outlet LSL sintético")
    ap.add_argument("--name", default="SimNSDB")
    ap.add_argument("--channels", type=int, default=8)
    ap.add_argument("--rate", type=float, default=250.0)
    ap.add_argument("--seconds", type=float, default=10.0)
    ap.add_argument("--record-db", default="", help="se dado: grava via lsl_to_csv e importa no nsdb")
    ap.add_argument("--bin", default="./target/release/nsdb")
    args = ap.parse_args()

    try:
        import pylsl
    except ImportError:
        print("pylsl não instalado. Rode: pip install pylsl", file=sys.stderr)
        return 2

    info = pylsl.StreamInfo(args.name, "EEG", args.channels, args.rate, "float32", "sim-nsdb-1")
    outlet = pylsl.StreamOutlet(info)
    stop = threading.Event()

    def send():
        i = 0
        while not stop.is_set():
            t = i / args.rate
            outlet.push_sample([
                50.0 * math.sin(2 * math.pi * (8.0 + c) * t) for c in range(args.channels)
            ])
            i += 1
            time.sleep(1.0 / args.rate)

    th = threading.Thread(target=send, daemon=True)
    th.start()
    print(f"outlet LSL '{args.name}' publicando {args.channels}ch @ {args.rate}Hz por {args.seconds}s…")
    try:
        if args.record_db:
            r = subprocess.run(
                [sys.executable, "scripts/lsl_to_csv.py", "--stream-name", args.name,
                 "--seconds", str(args.seconds), "--out", "/tmp/sim-lsl.csv"],
                capture_output=True, text=True, timeout=args.seconds + 30)
            print(r.stdout.strip().splitlines()[-1] if r.stdout.strip() else r.stderr[-300:])
            n = sum(1 for _ in open("/tmp/sim-lsl.csv")) - 1
            imp = subprocess.run(
                [args.bin, "--db", args.record_db, "record", "--source", "csv:/tmp/sim-lsl.csv",
                 "--rate", str(int(args.rate)), "--session", "sim-lsl"],
                capture_output=True, text=True)
            import json
            d = json.loads(imp.stdout)
            print(f"nsdb: {d['samples_per_channel']} amostras importadas (csv linhas={n}) ✔")
            stop.set()
            time.sleep(0.2)
            return 0
        time.sleep(args.seconds)
        return 0
    finally:
        stop.set()


if __name__ == "__main__":
    raise SystemExit(main())
