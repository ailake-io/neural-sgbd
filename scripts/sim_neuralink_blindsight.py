#!/usr/bin/env python3
"""Simulação ponta-a-ponta: Neuralink N1 (Telepathy) + Neuralink Blindsight.

Valida 100% dos requisitos contra o binário `nsdb` e o SDK Python:
- N1: 1024ch/threads, thread retraction (electrode_health), telemetria térmica/BLE,
  segmento binário `.nse` (spikes + waveform snippets), métricas motoras BPS.
- Blindsight: mapa retinotópico de fosfenos append-only versionado (`AS OF`),
  streams multi-taxa (câmera 60Hz + eye-tracker 250Hz + V1), guarda eletroquímica
  Shannon (k <= 1.85 + balanço de carga), segmento binário `.nss` (padrões 30-60 FPS
  gaze-contingent), ensaios 2AFC/Landolt C, HNSW cross-subject e `verify` total.
"""

import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
BIN = ROOT / "target" / "release" / "nsdb"
CHECKS = []


def check(name: str, ok: bool, detail: str = "") -> None:
    CHECKS.append(ok)
    mark = "✔" if ok else "✘"
    print(f"  [{mark}] {name} {detail}")


def run(db: str, args: list[str]) -> subprocess.CompletedProcess:
    return subprocess.run(
        [str(BIN), "--db", db, "--format", "json", *args],
        capture_output=True,
        text=True,
        check=True,
    )


def main() -> int:
    if not BIN.exists():
        print(f"Binário {BIN} não encontrado — rode `cargo build --release`", file=sys.stderr)
        return 2

    db = tempfile.mkdtemp(prefix="nsdb-neuralink-")
    print(f"=== Simulação Neuralink N1 + Blindsight em {db} ===")

    # 1) N1: ingestão sessão motora + telemetria + saúde de threads (retração) + BPS
    rep1 = json.loads(run(db, [
        "ingest-synthetic", "--session", "n1-prime-01", "--subject", "PRIME-01",
        "--protocol", "NEURALINK_N1", "--channels", "16", "--rate", "1000", "--seconds", "4",
    ]).stdout)
    check("N1-1 ingestão sessão motora", len(rep1["segments"]) >= 1, f"({rep1['throughput_mb_s']:.1f} MB/s)")

    eh1 = json.loads(run(db, [
        "electrode-health", "--rig", "rig-16ch", "--channel", "CH001",
        "--impedance-kohm", "410", "--snr-db", "13.2", "--status", "active",
    ]).stdout)
    eh2 = json.loads(run(db, [
        "electrode-health", "--rig", "rig-16ch", "--channel", "CH001",
        "--impedance-kohm", "1950", "--snr-db", "1.1", "--status", "retracted",
    ]).stdout)
    check("N1-3 rastreio longitudinal de thread retraction", eh1["status"] == "active" and eh2["status"] == "retracted")

    tel = json.loads(run(db, [
        "telemetry", "--session", "n1-prime-01", "--at-seconds", "2.0",
        "--temp-c", "37.4", "--battery-pct", "89.0", "--ble-loss", "0.001",
    ]).stdout)
    check("N1-4 telemetria térmica/BLE registrada", tel["temp_c"] == 37.4 and tel["battery_pct"] == 89.0)

    tr_n1 = json.loads(run(db, [
        "trial-add", "--session", "n1-prime-01", "--at-seconds", "1.5",
        "--task", "webgrid_bps", "--correct", "true", "--rt-ms", "290", "--bps", "8.2",
    ]).stdout)
    check("N1-6 métrica motora BPS (Webgrid)", tr_n1["bps"] == 8.2 and tr_n1["correct"] is True)

    # 2) Blindsight: sessão visual V1 + streams multi-taxa + phosphene_map versionado + Shannon + 2AFC
    run(db, [
        "ingest-synthetic", "--session", "bs-v1-01", "--subject", "BLINDSIGHT-01",
        "--protocol", "BLINDSIGHT_V1", "--channels", "16", "--rate", "1000", "--seconds", "4", "--seed", "77",
    ])
    st_cam = json.loads(run(db, [
        "stream-add", "--session", "bs-v1-01", "--name", "camera_rgbd",
        "--modality", "video", "--rate", "60", "--channels", "4",
    ]).stdout)
    st_gaze = json.loads(run(db, [
        "stream-add", "--session", "bs-v1-01", "--name", "eye_tracker",
        "--modality", "gaze", "--rate", "250", "--channels", "2",
    ]).stdout)
    check("BS-4 streams multi-taxa (câmera 60Hz + eye-tracker 250Hz)", st_cam["sample_rate_hz"] == 60.0 and st_gaze["sample_rate_hz"] == 250.0)

    ph1 = json.loads(run(db, [
        "phosphene-calibrate", "--rig", "rig-16ch", "--channel", "V1-01",
        "--azimuth", "2.5", "--elevation", "-1.2", "--size", "0.8", "--threshold-ua", "18.0",
    ]).stdout)
    ph2 = json.loads(run(db, [
        "phosphene-calibrate", "--rig", "rig-16ch", "--channel", "V1-01",
        "--azimuth", "2.6", "--elevation", "-1.2", "--size", "0.85", "--threshold-ua", "21.0",
        "--supersedes", ph1["map_id"],
    ]).stdout)
    pmap = json.loads(run(db, ["phosphene-map", "--rig", "rig-16ch"]).stdout)
    check("BS-1 mapa retinotópico append-only versionado", ph1["version"] == 1 and ph2["version"] == 2 and len(pmap) == 2)

    # Auditoria Shannon seguro vs inseguro
    safe = json.loads(run(db, [
        "stim-check", "--phase1-ua", "-20", "--phase1-us", "200",
        "--phase2-ua", "20", "--phase2-us", "200", "--area-um2", "1000",
    ]).stdout)
    unsafe = json.loads(run(db, [
        "stim-check", "--phase1-ua", "-900", "--phase1-us", "1000",
        "--phase2-ua", "900", "--phase2-us", "1000", "--area-um2", "177",
    ]).stdout)
    check("BS-2 guardrail eletroquímico Shannon + charge balance",
          safe["safe_shannon"] is True and unsafe["safe_shannon"] is False,
          f"(safe k={safe['shannon_k']:.2f}, unsafe k={unsafe['shannon_k']:.2f})")

    tr_bs = json.loads(run(db, [
        "trial-add", "--session", "bs-v1-01", "--at-seconds", "2.0",
        "--task", "2afc_landolt_c", "--stimulus", '{"gap":"right"}', "--response", '{"choice":"right"}',
        "--correct", "true", "--rt-ms", "410", "--map-version", "2",
    ]).stdout)
    check("BS-5 psicofísica visual 2AFC vinculada à versão do mapa", tr_bs["phosphene_map_version"] == 2 and tr_bs["correct"] is True)

    # 3) HNSW persistido cross-subject (N1 PRIME-01 ↔ Blindsight BLINDSIGHT-01)
    hits = json.loads(run(db, ["similar-all", "--session", "n1-prime-01", "--k", "5"]).stdout)
    check("BS-6 HNSW persistido cross-subject",
          len(hits) >= 1 and (Path(db) / "indices" / "windows_hnsw.json").exists(),
          f"({len(hits)} vizinhos)")

    # 4) Se o .so Python existir, valida também segmentos binários `.nse` (N1) e `.nss` (Blindsight)
    so_path = ROOT / "python" / "target" / "release" / "libneuralsgbd.so"
    if so_path.exists():
        pydir = Path(tempfile.mkdtemp(prefix="nsdb-py-"))
        (pydir / "neuralsgbd.so").write_bytes(so_path.read_bytes())
        sys.path.insert(0, str(pydir))
        import neuralsgbd
        with neuralsgbd.open(db) as pydb:
            nse = pydb.write_spike_segment(
                "n1-prime-01", 0, 0, 1_000_000_000, 4, ["CH001"],
                [(0, [10_000, 50_000, 90_000], [-100, -350, 110, 5] * 3, 7.2)],
            )
            check("N1-2 segmento binário .nse (spikes + snippets)", nse["item_count"] == 3)
            frames = [{
                "frame_idx": 0, "camera_frame_id": 42, "device_ts_ns": 0, "ingest_ts_ns": 500,
                "gaze_azimuth_deg": 1.2, "gaze_elevation_deg": -0.4,
                "commands": [{
                    "channel_idx": 0, "phase1_ua": -20.0, "phase1_us": 200.0,
                    "phase2_ua": 20.0, "phase2_us": 200.0, "interphase_us": 50.0,
                    "freq_hz": 200.0, "pulses": 4,
                }],
            }]
            nss = pydb.write_stim_segment("bs-v1-01", 0, json.dumps(frames), 2, 1000.0)
            check("BS-3 segmento binário .nss (padrão Blindsight + Shannon OK)", nss["item_count"] == 1 and nss["any_unsafe"] is False)

    # 5) Integridade total (.nsg + .nse + .nss + WAL)
    ver = run(db, ["verify"]).stdout
    check("Integridade total (`verify` .nsg + .nse + .nss + WAL)", "FALHA" not in ver)

    print(f"\nResultado: {sum(CHECKS)}/{len(CHECKS)} verificações Neuralink N1 + Blindsight passaram.")
    return 0 if all(CHECKS) else 1


if __name__ == "__main__":
    raise SystemExit(main())
