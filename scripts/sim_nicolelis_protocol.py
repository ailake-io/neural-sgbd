#!/usr/bin/env python3
"""Ensaio SIMULADO estilo Nicolelis (Carmena et al. 2003), sem hardware.

Simula, concorrentemente:
- ensemble neural multi-área (M1/PMd/S1, prefixos nos canais) @1000Hz por CSV
- sEMG de braço @250Hz e cinemática de joystick @100Hz (sessões próprias)
- modos pole-control → brain-control, trials, pulso de estimulação (anotações)
- unidade isolada M1 + spikes; escala longitudinal; SPLIT BY subject

As três gravações rodam EM PARALELO (como dispositivos simultâneos reais),
de modo que as timelines de ingestão se sobrepõem e o ALIGN_NEAREST funciona.
Cada etapa tem assert; ao final imprime checklist do protocolo.

Uso: python3 scripts/sim_nicolelis_protocol.py [--db /tmp/nic-sim.nsdb]
"""
import argparse
import json
import math
import random
import shutil
import subprocess
import sys
import time

BIN = "./target/release/nsdb"
DB = "/tmp/nic-sim.nsdb"
CHECKS = []


def check(label, ok, detail=""):
    CHECKS.append(ok)
    print(f"[{'PASS' if ok else 'FAIL'}] {label} {detail}")


def run(args, **kw):
    return subprocess.run([BIN, "--db", DB] + args, capture_output=True, text=True, **kw)


def gen_csv(path, names, rate, seconds, seed, amp=800.0):
    rng = random.Random(seed)
    with open(path, "w") as f:
        f.write(",".join(names) + "\n")
        for i in range(int(rate * seconds)):
            t = i / rate
            row = []
            for c in range(len(names)):
                v = amp * math.sin(2 * math.pi * (8 + c) * t) + rng.uniform(-30, 30)
                row.append(f"{v:.1f}")
            f.write(",".join(row) + "\n")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--db", default="/tmp/nic-sim.nsdb")
    ap.add_argument("--seconds", type=float, default=12.0)
    args = ap.parse_args()
    global DB
    DB = args.db
    shutil.rmtree(DB, ignore_errors=True)
    sec = args.seconds

    neural_names = [f"M1-{i:02d}" for i in range(1, 5)] + [f"PMd-{i:02d}" for i in range(1, 5)] + [f"S1-{i:02d}" for i in range(1, 5)]
    gen_csv("/tmp/nic-neural.csv", neural_names, 1000, sec, seed=1)
    gen_csv("/tmp/nic-emg.csv", [f"EMG{i}" for i in range(1, 5)], 250, sec, seed=2, amp=400)
    gen_csv("/tmp/nic-kin.csv", ["JoyX", "JoyY"], 100, sec, seed=3, amp=100)

    # --- gravações concorrentes (dispositivos simultâneos) ---
    procs = []
    for src, rate, sess in [
        ("csv:/tmp/nic-neural.csv", 1000, "brain-001"),
        ("csv:/tmp/nic-emg.csv", 250, "emg-001"),
        ("csv:/tmp/nic-kin.csv", 100, "kin-001"),
    ]:
        procs.append(subprocess.Popen(
            [BIN, "--db", DB, "record", "--source", src, "--rate", str(rate), "--pace",
             "--session", sess, "--subject", "monkey-c", "--protocol", "BMI_REACH"],
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True))
    reports = []
    for p in procs:
        out = p.communicate()[0]
        if p.returncode != 0:
            print("record falhou:\n", out[-800:])
            return 1
        reports.append(json.loads(out))
    check("R6 gravação multi-modal concorrente (neural+EMG+cinemática)",
          all(r["samples_per_channel"] > 0 for r in reports),
          f"neural={reports[0]['samples_per_channel']} emg={reports[1]['samples_per_channel']} kin={reports[2]['samples_per_channel']}")

    # --- eventos de protocolo (R3/R9) ---
    run(["annotate", "--session", "brain-001", "--at-seconds", "0", "--kind", "mode_change",
         "--payload", '{"mode":"pole-control","task":"train_decoder"}'])
    run(["annotate", "--session", "brain-001", "--at-seconds", "5", "--kind", "mode_change",
         "--payload", '{"mode":"brain-control","decoder":"wiener","trained_on":"pole-001"}'])
    for t, tgt in [(6.0, "left"), (8.0, "right"), (10.0, "left")]:
        run(["annotate", "--session", "brain-001", "--at-seconds", str(t), "--kind", "trial",
             "--payload", json.dumps({"task": "reach", "target": tgt, "result": "hit"})])
    ann = run(["annotations", "--session", "brain-001"]).stdout
    check("R3 modos pole→brain + trials anotados",
          ann.count("mode_change") >= 2 and ann.count("trial") >= 3, f"({ann.count(chr(10))} anotações)")

    run(["pulse-add", "--session", "brain-001", "--at-seconds", "10.5",
         "--channel", "S1-01", "--amplitude-ua", "40", "--freq-hz", "100", "--width-ms", "0.2"])
    pulses = run(["pulse-list", "--session", "brain-001"]).stdout
    check("R9 pulso de estimulação registrado", "S1-01" in pulses)

    # --- unidade + spikes (R1/R2 parcial: canal/área modelados) ---
    out = run(["unit-register", "--session", "brain-001", "--channel", "M1-01",
               "--area", "M1", "--quality", "0.9"]).stdout
    unit = out.split()[1] if out.split() else ""
    run(["spike-add", "--unit", unit, "--at-seconds", "5.0,5.01,5.02,6.0"])
    spikes = run(["spike-list", "--unit", unit]).stdout
    check("R1 unidade multi-área + spikes", unit.startswith("unit-") and spikes.count("device") == 4,
          f"({unit})")

    # --- ALIGN_NEAREST multi-taxa (R6) ---
    al = run(["align", "--primary", "brain-001", "--secondary", "emg-001", "--target-rate", "250"])
    import re as _re
    m = _re.search(r"amostras alinhadas: (\d+)", al.stdout)
    n_aligned = int(m.group(1)) if m else 0
    check("R6 ALIGN_NEAREST neural1000 × EMG250 (overlap real >1000 amostras)",
          n_aligned > 1000, f"({n_aligned} amostras; esperado ~{int(sec*250)})")

    # --- janelas + longitudinal (R7/R8) ---
    qw = json.loads(run(["query-windows", "--session", "brain-001", "--duration-s", "1",
                          "--step-s", "1", "--json"]).stdout)
    check("R7 SIGNAL_WINDOWS com estatísticas", len(qw["windows"]) >= 5,
          f"({len(qw['windows'])} janelas, {qw['explain']['blocks_read']} blocos lidos)")
    run(["assess", "--subject", "monkey-c", "--scale", "BMI_accuracy", "--score", "0.87"])
    split = run(["split", "--ratio", "0.5", "--seed", "42"]).stdout
    check("R8 longitudinal + SPLIT BY subject", "monkey-c" in split)

    v = run(["verify"])
    check("integridade total do banco simulado", "FALHA" not in v.stdout)

    print(f"\n{sum(CHECKS)}/{len(CHECKS)} verificações do protocolo simulado passaram")
    return 0 if all(CHECKS) else 1


if __name__ == "__main__":
    raise SystemExit(main())
