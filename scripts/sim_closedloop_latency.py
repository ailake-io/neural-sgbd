#!/usr/bin/env python3
"""Latência closed-loop SIMULADA via SSE: gravação paced (CSV) + subscribe.

Mede, para cada evento SSE, receipt_wallclock − ingest_ts do frame.
Isso modela um decodificador EXTERNO via rede/HTTP. O caminho <90ms do
protocolo Nicolelis é o ring buffer embutido no mesmo processo (sem rede);
este script quantifica honestamente o caminho HTTP/SSE.

Uso: python3 scripts/sim_closedloop_latency.py
"""
import http.client
import json
import math
import shutil
import subprocess
import sys
import time

BIN = "./target/release/nsdb"
DB = "/tmp/sim-latency.nsdb"
PORT = 17883


def pct(sorted_vals, q):
    if not sorted_vals:
        return -1
    return sorted_vals[min(int(q * len(sorted_vals)), len(sorted_vals) - 1)]


def main():
    shutil.rmtree(DB, ignore_errors=True)
    with open("/tmp/latency.csv", "w") as f:
        f.write("Cz,Pz\n")
        for i in range(250 * 20):
            f.write(f"{int(500 * math.sin(i / 5))},{int(300 * math.cos(i / 9))}\n")

    server = subprocess.Popen([BIN, "--db", DB, "serve", "--port", str(PORT), "--node-id", "latency"],
                              stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    rec = None
    try:
        time.sleep(1.0)
        rec = subprocess.Popen(
            [BIN, "--db", DB, "record", "--source", "csv:/tmp/latency.csv",
             "--rate", "250", "--pace", "--session", "lat-sess"],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        conn = http.client.HTTPConnection("127.0.0.1", PORT, timeout=30)
        conn.request("GET", "/api/stream/tail?session=lat-sess")
        resp = conn.getresponse()
        latencies = []
        deadline = time.time() + 25
        buf = b""
        while time.time() < deadline and len(latencies) < 30:
            chunk = resp.read1(4096) if hasattr(resp, "read1") else resp.read(4096)
            if not chunk:
                break
            buf += chunk
            while b"\n\n" in buf:
                line, buf = buf.split(b"\n\n", 1)
                receipt = time.time_ns()
                for part in line.split(b"\n"):
                    if part.startswith(b"data: "):
                        ev = json.loads(part[6:])
                        latencies.append((receipt - ev["ingest_ts_ns"]) / 1e6)
        latencies.sort()
        if len(latencies) < 5:
            print(f"FAIL: apenas {len(latencies)} eventos recebidos")
            return 1
        print(f"eventos SSE: {len(latencies)}")
        print(f"latência p50={pct(latencies,0.5):.0f}ms p95={pct(latencies,0.95):.0f}ms max={latencies[-1]:.0f}ms")
        print("(caminho de rede HTTP/SSE com poll de 200ms no servidor;")
        print(" o loop <90ms do protocolo é o ring buffer embutido no processo)")
        return 0 if pct(latencies, 0.95) < 1000 else 1
    finally:
        if rec and rec.poll() is None:
            rec.kill()
        server.kill()


if __name__ == "__main__":
    raise SystemExit(main())
