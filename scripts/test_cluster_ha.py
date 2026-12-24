#!/usr/bin/env python3
"""Teste E2E real de Cluster HA (v0.7.0):
1. Sobe 3 nós `nsdb serve --raft` em portas locais distintas.
2. Verifica eleição de líder único com quorum 2/3.
3. Propõe CatalogCommand via seguidor (redirecionamento automático ao líder) e valida replicação nos 3 nós.
4. FAILOVER REAL: derruba o líder (kill), aguarda reeleição entre os 2 nós restantes e commita nova escrita via `nsdb cluster propose`.
5. Placement distribuído direto na ingestão (`--shard-targets local,<peer>`) + fan-out `query-windows --peers`.
6. Replicação incremental de WAL (`nsdb cluster replicate-wal`) + verificação CRC32 no standby.
"""
import json, os, socket, subprocess, tempfile, time, urllib.request

BIN = os.path.abspath("target/release/nsdb")

def free_port():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    p = s.getsockname()[1]
    s.close()
    return p

def get_json(url):
    with urllib.request.urlopen(url, timeout=3) as r:
        return json.loads(r.read().decode())

def run_cli(*args):
    p = subprocess.run([BIN, *args], capture_output=True, text=True)
    assert p.returncode == 0, f"CLI falhou: {args}\nstdout={p.stdout}\nstderr={p.stderr}"
    return p.stdout

def wait_leader(urls, timeout=12.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        leaders = []
        for u in urls:
            try:
                st = get_json(f"{u}/api/cluster/status")
                if st.get("role") == "Leader":
                    leaders.append((u, st))
            except Exception:
                pass
        if len(leaders) == 1:
            return leaders[0]
        time.sleep(0.2)
    raise AssertionError(f"nenhum líder único eleito em {urls}")

def main():
    with tempfile.TemporaryDirectory(prefix="nsdb_ha_") as tmp:
        ports = [free_port() for _ in range(3)]
        urls = [f"http://127.0.0.1:{p}" for p in ports]
        dbs = [os.path.join(tmp, f"node{i+1}") for i in range(3)]
        procs = {}
        try:
            for i in range(3):
                peers = ",".join(u for j, u in enumerate(urls) if j != i)
                procs[urls[i]] = subprocess.Popen(
                    [BIN, "--db", dbs[i], "serve",
                     "--host", "127.0.0.1", "--port", str(ports[i]),
                     "--node-id", f"node-{i+1}",
                     "--advertise-url", urls[i],
                     "--peers", peers, "--raft"],
                    stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                )

            # 1) Eleição de líder único com quorum 2/3
            leader_url, lst = wait_leader(urls)
            print(f"  [✔] Eleição Raft 3 nós: líder={lst['node_id']} ({leader_url}) termo={lst['current_term']} quorum={lst['quorum_size']}/{lst['cluster_size']}")

            # 2) Proposta via seguidor (encaminhamento transparente ao líder) + replicação nos 3 nós
            followers = [u for u in urls if u != leader_url]
            cmd1 = json.dumps({"op": "upsert_subject", "subject_id": "HA-S01", "label": "Paciente HA 1", "protocol": "NEURALINK_N1"})
            out1 = json.loads(run_cli("cluster", "propose", "--nodes", followers[0], "--cmd-json", cmd1))
            assert out1["committed"] is True and out1["replicated_to"] >= 2, f"propose falhou: {out1}"
            time.sleep(0.4)
            for u in urls:
                sess = get_json(f"{u}/api/sessions")
                assert any(s["subject_id"] == "HA-S01" for s in sess["subjects"]), f"HA-S01 ausente em {u}"
            print(f"  [✔] Proposta via seguidor replicada e aplicada nos 3 catálogos (idx={out1['index']}, acks={out1['replicated_to']})")

            # 3) FAILOVER REAL: derruba o líder, elege novo líder nos 2 sobreviventes e commita HA-S02
            procs[leader_url].terminate()
            procs[leader_url].wait(timeout=5)
            del procs[leader_url]
            survivors = followers
            new_leader_url, nlst = wait_leader(survivors, timeout=12.0)
            assert new_leader_url != leader_url and nlst["current_term"] > lst["current_term"]
            cmd2 = json.dumps({"op": "upsert_subject", "subject_id": "HA-S02", "label": "Pós-Failover", "protocol": "BLINDSIGHT"})
            # Passa inclusive o líder morto na lista para provar failover automático do cliente!
            out2 = json.loads(run_cli("cluster", "propose", "--nodes", ",".join(urls), "--cmd-json", cmd2))
            assert out2["committed"] is True, f"failover propose falhou: {out2}"
            time.sleep(0.4)
            for u in survivors:
                sess = get_json(f"{u}/api/sessions")
                assert any(s["subject_id"] == "HA-S02" for s in sess["subjects"]), f"HA-S02 ausente em {u}"
            print(f"  [✔] Failover automático: novo líder={nlst['node_id']} (termo {nlst['current_term']}), HA-S02 commitado com 1 nó caído")

            # 4) Placement distribuído direto na ingestão (2 shards: local no survivor[0] + remoto no survivor[1])
            s0_idx = urls.index(survivors[0])
            dist = json.loads(run_cli(
                "--db", dbs[s0_idx], "ingest-synthetic",
                "--session", "sess-dist-ha", "--subject", "HA-S02",
                "--channels", "8", "--rate", "250", "--seconds", "2", "--flush-seconds", "2",
                "--shard-targets", f"local,{survivors[1]}",
                "--raft-nodes", ",".join(survivors),
            ))
            assert dist["segments_local"] == 1 and dist["segments_remote"] == 1 and dist["segments_fallback_local"] == 0, dist
            # Fan-out query-windows reunindo os 2 shards distribuídos
            qw = json.loads(run_cli(
                "--db", dbs[s0_idx], "--format", "json", "query-windows",
                "--session", "sess-dist-ha", "--duration-s", "1", "--step-s", "1",
                "--peers", survivors[1],
            ))
            assert len(qw["windows"]) == 2 and qw["windows"][0]["channels_used"] == 8, qw
            print(f"  [✔] Placement distribuído direto (1 shard local + 1 remoto) + fan-out mesclou todos os 8 canais")

            # 5) Replicação incremental de WAL (CRC32 + offset) para o peer standby
            wal_rep = json.loads(run_cli(
                "--db", dbs[s0_idx], "--format", "json", "cluster", "replicate-wal",
                "--session", "sess-dist-ha", "--peers", survivors[1],
            ))
            assert wal_rep["bytes_sent"] > 0 and wal_rep["peers_acked"] == 1, wal_rep
            s1_idx = urls.index(survivors[1])
            assert os.path.exists(os.path.join(dbs[s1_idx], "wal", "sess-dist-ha.wal"))
            # Verifica integridade CRC32 do WAL replicado no nó standby
            run_cli("--db", dbs[s1_idx], "verify")
            print(f"  [✔] Replicação incremental de WAL ({wal_rep['bytes_sent']} B, CRC32 verificado no standby)")

            print("\nCLUSTER_HA_E2E_ALL_OK (5/5 verificações passaram)")
        finally:
            for p in procs.values():
                p.terminate()
            for p in procs.values():
                try:
                    p.wait(timeout=5)
                except Exception:
                    p.kill()

if __name__ == "__main__":
    main()
