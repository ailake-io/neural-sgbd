#!/usr/bin/env python3
"""Ponte LSL -> CSV para o Neural-SGBD.

Equipamentos de laboratório (Intan RHX, g.tec, BrainProducts LiveAmp,
Muse via MuseLSL, OpenBCI GUI com LSL...) publicam streams Lab Streaming
Layer. Este script grava um stream LSL em CSV (cabeçalho = canais, valores
em µV) para então importar com:

    nsdb --db <db> record --source csv:<saida>.csv --rate <fs> --session <s>

Requer: pip install pylsl
Uso:
    python3 scripts/lsl_to_csv.py --stream-name "gUSBamp-1" --seconds 60 --out lsl.csv
    python3 scripts/lsl_to_csv.py --list   # lista streams LSL visíveis
"""
import argparse
import csv
import sys
import time


def main() -> int:
    ap = argparse.ArgumentParser(description="Grava stream LSL em CSV (µV)")
    ap.add_argument("--stream-name", default="", help="nome do stream (vazio = primeiro encontrado)")
    ap.add_argument("--stream-type", default="EEG")
    ap.add_argument("--seconds", type=float, default=60.0)
    ap.add_argument("--out", default="lsl.csv")
    ap.add_argument("--list", action="store_true", help="apenas listar streams visíveis")
    args = ap.parse_args()

    try:
        from pylsl import StreamInlet, resolve_streams
    except ImportError:
        print("pylsl não instalado. Rode: pip install pylsl", file=sys.stderr)
        return 2

    if args.list:
        for s in resolve_streams(wait_time=3.0):
            print(f"{s.name()!r} type={s.type()} channels={s.channel_count()} rate={s.nominal_srate()}Hz id={s.source_id()}")
        return 0

    found = resolve_streams(wait_time=10.0)
    if args.stream_name:
        streams = [s for s in found if s.name() == args.stream_name]
    else:
        streams = [s for s in found if s.type() == args.stream_type]
    if not streams:
        print("nenhum stream LSL encontrado", file=sys.stderr)
        return 1
    inlet = StreamInlet(streams[0])
    info = inlet.info()
    nch = info.channel_count()
    rate = info.nominal_srate()
    try:
        names = [info.desc().channel(i).name() or f"CH{i+1}" for i in range(nch)]
    except Exception:
        names = [f"CH{i+1}" for i in range(nch)]
    print(f"stream {info.name()!r}: {nch} canais @ {rate}Hz canais={names}")

    t_end = time.monotonic() + args.seconds
    with open(args.out, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(names)
        n = 0
        while time.monotonic() < t_end:
            sample, _ = inlet.pull_sample(timeout=1.0)
            if sample is not None:
                w.writerow(sample)
                n += 1
    print(f"{n} amostras gravadas em {args.out} (rate={rate}Hz)")
    print(f"importe com: nsdb record --source csv:{args.out} --rate {int(rate)} --session <sessao>")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
