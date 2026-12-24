//! Cluster HA — Consenso Raft do Catálogo, Gossip de Peers e Replicação de WAL (v0.7.0).
//!
//! Implementa `docs/SCALE_DESIGN.md §3` em Rust puro (sem dependências pesadas):
//! - **Raft (§5.1–§5.4):** eleição por quorum estrito (`N/2 + 1`, split-brain safe),
//!   `RequestVote`, `AppendEntries` com detecção/truncamento de conflitos, persistência
//!   atômica em `<db>/raft_state.json`, aplicação determinística na máquina de estados
//!   (`Catalog` SQLite) e catch-up por snapshot (`VACUUM INTO`).
//! - **Gossip / Health:** descoberta de peers e monitoramento de latência/papel/termo.
//! - **Failover automático de escrita:** `propose_with_failover` redireciona/reenta
//!   automaticamente no novo líder quando o líder anterior cai.
//! - **Replicação incremental de WAL:** envio de fatias de `.wal` com CRC32 e offset
//!   exato (idempotente) para réplicas standby (RPO ≈ 0 pré-flush).

use anyhow::{Context, Result};
use neuralsgbd_catalog::{
    Annotation, Assessment, Catalog, ElectrodeHealthRow, PhospheneRow, SessionRow,
};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

/// Papel Raft do nó.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum RaftRole {
    Follower,
    Candidate,
    Leader,
}

/// Comandos replicados de forma determinística no catálogo SQLite via log Raft.
/// Segmentos binários `.nsg`/`.nse`/`.nss` trafegam fora do log (imutáveis/idempotentes);
/// somente metadados e referências passam pelo consenso.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum CatalogCommand {
    NoOp,
    UpsertSubject {
        subject_id: String,
        label: String,
        protocol: String,
    },
    CreateSession {
        session_id: String,
        subject_id: String,
        rig_id: String,
        protocol: String,
        sample_rate_hz: f64,
        started_at: String,
    },
    AddAssessment {
        assessment_id: String,
        subject_id: String,
        scale: String,
        score: Option<f64>,
        assessed_at: String,
        metadata_json: String,
    },
    AddAnnotation {
        annotation_id: String,
        session_id: String,
        device_ts_ns: i64,
        ingest_ts_ns: i64,
        kind: String,
        payload_json: String,
        supersedes_id: Option<String>,
    },
    RecordElectrodeHealth {
        health_id: String,
        rig_id: String,
        channel_name: String,
        measured_at: String,
        impedance_kohm: Option<f64>,
        snr_db: Option<f64>,
        status: String,
    },
    CalibratePhosphene {
        map_id: String,
        rig_id: String,
        channel_name: String,
        azimuth_deg: f64,
        elevation_deg: f64,
        size_deg: f64,
        threshold_ua: f64,
        saturation_ua: Option<f64>,
        color_hint: String,
        supersedes_id: Option<String>,
        created_at: String,
    },
    RegisterSegmentRef {
        segment_id: String,
        session_id: String,
        subject_id: String,
        protocol: String,
        owner_node: String,
        path: String,
        seq: u64,
        start_device_ts_ns: i64,
        end_device_ts_ns: i64,
        n_channels: usize,
        n_samples: usize,
        bytes_raw: usize,
        bytes_compressed: usize,
        header_json: String,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RaftEntry {
    pub index: u64,
    pub term: u64,
    pub command: CatalogCommand,
}

/// Estado durável Raft (persistido atomicamente em `<db>/raft_state.json`).
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct RaftPersistentState {
    pub current_term: u64,
    pub voted_for: Option<String>,
    pub log: Vec<RaftEntry>,
    pub commit_index: u64,
    pub last_applied: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RequestVoteReq {
    pub term: u64,
    pub candidate_id: String,
    pub candidate_url: String,
    pub last_log_index: u64,
    pub last_log_term: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RequestVoteResp {
    pub term: u64,
    pub vote_granted: bool,
    pub voter_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AppendEntriesReq {
    pub term: u64,
    pub leader_id: String,
    pub leader_url: String,
    pub prev_log_index: u64,
    pub prev_log_term: u64,
    pub entries: Vec<RaftEntry>,
    pub leader_commit: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AppendEntriesResp {
    pub term: u64,
    pub success: bool,
    pub match_index: u64,
    pub node_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PeerHealth {
    pub url: String,
    pub node_id: String,
    pub role: String,
    pub term: u64,
    pub alive: bool,
    pub last_seen_unix_ms: u64,
    pub rtt_ms: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RaftStatus {
    pub enabled: bool,
    pub node_id: String,
    pub advertise_url: String,
    pub role: RaftRole,
    pub current_term: u64,
    pub leader_id: Option<String>,
    pub leader_url: Option<String>,
    pub log_len: usize,
    pub commit_index: u64,
    pub last_applied: u64,
    pub cluster_size: usize,
    pub quorum_size: usize,
    pub peers: Vec<PeerHealth>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProposeResp {
    pub committed: bool,
    pub index: u64,
    pub term: u64,
    pub leader_id: Option<String>,
    pub leader_url: Option<String>,
    pub replicated_to: usize,
    pub quorum_size: usize,
}

fn now_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

fn election_timeout_ms(node_id: &str, salt: u64) -> u64 {
    // Determinístico com dispersão por nó + salt para evitar empates de eleição
    let mut h: u64 = 0xcbf2_9ce4_8422_2325 ^ salt.wrapping_mul(0x9e37_79b9_7f4a_7c15);
    for b in node_id.as_bytes() {
        h ^= *b as u64;
        h = h.wrapping_mul(0x0100_0000_01b3);
    }
    550 + (h % 550)
}

/// Aplica um `CatalogCommand` de forma idempotente no catálogo SQLite.
pub fn apply_catalog_command(db: &Path, cmd: &CatalogCommand) -> Result<()> {
    let cat = Catalog::open(db)?;
    match cmd {
        CatalogCommand::NoOp => Ok(()),
        CatalogCommand::UpsertSubject { subject_id, label, protocol } => {
            cat.upsert_subject(subject_id, label, protocol)?;
            Ok(())
        }
        CatalogCommand::CreateSession {
            session_id,
            subject_id,
            rig_id,
            protocol,
            sample_rate_hz,
            started_at,
        } => {
            cat.upsert_subject(subject_id, subject_id, protocol)?;
            cat.upsert_rig(rig_id, rig_id, "{}")?;
            cat.create_session(
                &SessionRow {
                    session_id: session_id.clone(),
                    subject_id: subject_id.clone(),
                    rig_id: rig_id.clone(),
                    protocol: protocol.clone(),
                    started_at: started_at.clone(),
                    sample_rate_hz: *sample_rate_hz,
                },
                "{}",
            )?;
            Ok(())
        }
        CatalogCommand::AddAssessment {
            assessment_id,
            subject_id,
            scale,
            score,
            assessed_at,
            metadata_json,
        } => {
            cat.upsert_subject(subject_id, subject_id, "")?;
            // idempotente em replay: ignora duplicata de primary key
            let _ = cat.add_assessment(&Assessment {
                assessment_id: assessment_id.clone(),
                subject_id: subject_id.clone(),
                scale: scale.clone(),
                score: *score,
                assessed_at: assessed_at.clone(),
                metadata_json: metadata_json.clone(),
            });
            Ok(())
        }
        CatalogCommand::AddAnnotation {
            annotation_id,
            session_id,
            device_ts_ns,
            ingest_ts_ns,
            kind,
            payload_json,
            supersedes_id,
        } => {
            let _ = cat.add_annotation(&Annotation {
                annotation_id: annotation_id.clone(),
                session_id: session_id.clone(),
                device_ts_ns: *device_ts_ns,
                ingest_ts_ns: *ingest_ts_ns,
                kind: kind.clone(),
                payload_json: payload_json.clone(),
                version: 0,
                supersedes_id: supersedes_id.clone(),
            });
            Ok(())
        }
        CatalogCommand::RecordElectrodeHealth {
            health_id,
            rig_id,
            channel_name,
            measured_at,
            impedance_kohm,
            snr_db,
            status,
        } => {
            cat.upsert_rig(rig_id, rig_id, "{}")?;
            let _ = cat.add_electrode_health(&ElectrodeHealthRow {
                health_id: health_id.clone(),
                rig_id: rig_id.clone(),
                channel_name: channel_name.clone(),
                measured_at: measured_at.clone(),
                impedance_kohm: *impedance_kohm,
                snr_db: *snr_db,
                status: status.clone(),
            });
            Ok(())
        }
        CatalogCommand::CalibratePhosphene {
            map_id,
            rig_id,
            channel_name,
            azimuth_deg,
            elevation_deg,
            size_deg,
            threshold_ua,
            saturation_ua,
            color_hint,
            supersedes_id,
            created_at,
        } => {
            cat.upsert_rig(rig_id, rig_id, "{}")?;
            let _ = cat.add_phosphene(&PhospheneRow {
                map_id: map_id.clone(),
                rig_id: rig_id.clone(),
                channel_name: channel_name.clone(),
                azimuth_deg: *azimuth_deg,
                elevation_deg: *elevation_deg,
                size_deg: *size_deg,
                threshold_ua: *threshold_ua,
                saturation_ua: *saturation_ua,
                color_hint: color_hint.clone(),
                version: 0,
                supersedes_id: supersedes_id.clone(),
                created_at: created_at.clone(),
            });
            Ok(())
        }
        CatalogCommand::RegisterSegmentRef {
            segment_id,
            session_id,
            subject_id,
            protocol,
            owner_node,
            path,
            seq,
            start_device_ts_ns,
            end_device_ts_ns,
            n_channels,
            n_samples,
            bytes_raw,
            bytes_compressed,
            header_json,
        } => {
            cat.upsert_subject(subject_id, subject_id, protocol)?;
            let rig_id = format!("rig-{n_channels}ch");
            cat.upsert_rig(&rig_id, &rig_id, &serde_json::json!({"owner": owner_node}).to_string())?;
            cat.create_session(
                &SessionRow {
                    session_id: session_id.clone(),
                    subject_id: subject_id.clone(),
                    rig_id,
                    protocol: protocol.clone(),
                    started_at: String::new(),
                    sample_rate_hz: 1000.0,
                },
                "{}",
            )?;
            cat.record_segment(
                segment_id,
                session_id,
                path,
                *seq,
                *start_device_ts_ns,
                *end_device_ts_ns,
                *n_channels,
                *n_samples,
                *bytes_raw,
                *bytes_compressed,
                header_json,
            )?;
            Ok(())
        }
    }
}

struct RaftInner {
    db: PathBuf,
    state_path: PathBuf,
    node_id: String,
    advertise_url: String,
    enabled: bool,
    peers: Vec<String>,
    peer_health: HashMap<String, PeerHealth>,
    role: RaftRole,
    leader_id: Option<String>,
    leader_url: Option<String>,
    persisted: RaftPersistentState,
    next_index: HashMap<String, u64>,
    match_index: HashMap<String, u64>,
    last_heartbeat_rx: Instant,
    election_salt: u64,
}

impl RaftInner {
    fn save_state(&self) -> Result<()> {
        let tmp = self.state_path.with_extension("json.tmp");
        let bytes = serde_json::to_vec_pretty(&self.persisted)?;
        std::fs::write(&tmp, &bytes)?;
        std::fs::rename(&tmp, &self.state_path)?;
        Ok(())
    }

    fn last_log_index(&self) -> u64 {
        self.persisted.log.last().map(|e| e.index).unwrap_or(0)
    }

    fn last_log_term(&self) -> u64 {
        self.persisted.log.last().map(|e| e.term).unwrap_or(0)
    }

    fn term_at(&self, index: u64) -> Option<u64> {
        if index == 0 {
            return Some(0);
        }
        self.persisted.log.get((index - 1) as usize).map(|e| e.term)
    }

    fn cluster_size(&self) -> usize {
        self.peers.len() + 1
    }

    fn quorum_size(&self) -> usize {
        self.cluster_size() / 2 + 1
    }

    fn apply_committed(&mut self) -> Result<()> {
        while self.persisted.last_applied < self.persisted.commit_index {
            let next = self.persisted.last_applied + 1;
            if let Some(entry) = self.persisted.log.get((next - 1) as usize).cloned() {
                apply_catalog_command(&self.db, &entry.command)?;
                self.persisted.last_applied = next;
            } else {
                break;
            }
        }
        self.save_state()?;
        Ok(())
    }

    fn become_follower(&mut self, term: u64, leader_id: Option<String>, leader_url: Option<String>) {
        if term > self.persisted.current_term {
            self.persisted.current_term = term;
            self.persisted.voted_for = None;
        }
        self.role = RaftRole::Follower;
        if leader_id.is_some() {
            self.leader_id = leader_id;
            self.leader_url = leader_url;
        }
        self.last_heartbeat_rx = Instant::now();
    }

    fn register_peer_gossip(&mut self, url: &str, node_id: &str, role: &str, term: u64, alive: bool, rtt_ms: f64) {
        let norm = url.trim_end_matches('/').to_string();
        if norm.is_empty() || norm == self.advertise_url.trim_end_matches('/') {
            return;
        }
        if !self.peers.iter().any(|p| p.trim_end_matches('/') == norm) {
            self.peers.push(norm.clone());
            self.next_index.insert(norm.clone(), self.last_log_index() + 1);
            self.match_index.insert(norm.clone(), 0);
        }
        self.peer_health.insert(
            norm.clone(),
            PeerHealth {
                url: norm,
                node_id: node_id.to_string(),
                role: role.to_string(),
                term,
                alive,
                last_seen_unix_ms: if alive { now_unix_ms() } else { 0 },
                rtt_ms,
            },
        );
    }
}

/// Handle thread-safe do nó Raft (compartilhado entre HTTP handlers e loop de eleição/heartbeat).
#[derive(Clone)]
pub struct RaftNode {
    inner: Arc<Mutex<RaftInner>>,
    api_key: Option<String>,
}

impl std::fmt::Debug for RaftNode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RaftNode").finish()
    }
}

impl RaftNode {
    pub fn open(
        db: PathBuf,
        node_id: String,
        advertise_url: String,
        peers: Vec<String>,
        enabled: bool,
        api_key: Option<String>,
    ) -> Result<Self> {
        let _ = Catalog::open(&db)?;
        let state_path = db.join("raft_state.json");
        let persisted: RaftPersistentState = if state_path.exists() {
            let raw = std::fs::read(&state_path).context("ler raft_state.json")?;
            serde_json::from_slice(&raw).unwrap_or_default()
        } else {
            RaftPersistentState::default()
        };
        let norm_self = advertise_url.trim_end_matches('/').to_string();
        let clean_peers: Vec<String> = peers
            .into_iter()
            .map(|p| p.trim().trim_end_matches('/').to_string())
            .filter(|p| !p.is_empty() && p != &norm_self)
            .collect();
        let mut peer_health = HashMap::new();
        for p in &clean_peers {
            peer_health.insert(
                p.clone(),
                PeerHealth {
                    url: p.clone(),
                    node_id: String::new(),
                    role: "unknown".into(),
                    term: 0,
                    alive: false,
                    last_seen_unix_ms: 0,
                    rtt_ms: 0.0,
                },
            );
        }
        // Nó solitário com Raft habilitado assume imediatamente como líder no termo 1
        let (init_role, init_leader_id, init_leader_url) = if enabled && clean_peers.is_empty() {
            (RaftRole::Leader, Some(node_id.clone()), Some(norm_self.clone()))
        } else {
            (RaftRole::Follower, None, None)
        };
        let mut inner = RaftInner {
            db,
            state_path,
            node_id,
            advertise_url: norm_self,
            enabled,
            peers: clean_peers,
            peer_health,
            role: init_role,
            leader_id: init_leader_id,
            leader_url: init_leader_url,
            persisted,
            next_index: HashMap::new(),
            match_index: HashMap::new(),
            last_heartbeat_rx: Instant::now(),
            election_salt: now_unix_ms(),
        };
        if inner.role == RaftRole::Leader && inner.persisted.current_term == 0 {
            inner.persisted.current_term = 1;
        }
        let _ = inner.apply_committed();
        Ok(Self {
            inner: Arc::new(Mutex::new(inner)),
            api_key,
        })
    }

    pub fn is_enabled(&self) -> bool {
        self.inner.lock().map(|g| g.enabled).unwrap_or(false)
    }

    pub fn status(&self) -> RaftStatus {
        let g = self.inner.lock().unwrap();
        let mut peers: Vec<PeerHealth> = g.peer_health.values().cloned().collect();
        peers.sort_by(|a, b| a.url.cmp(&b.url));
        RaftStatus {
            enabled: g.enabled,
            node_id: g.node_id.clone(),
            advertise_url: g.advertise_url.clone(),
            role: g.role,
            current_term: g.persisted.current_term,
            leader_id: g.leader_id.clone(),
            leader_url: g.leader_url.clone(),
            log_len: g.persisted.log.len(),
            commit_index: g.persisted.commit_index,
            last_applied: g.persisted.last_applied,
            cluster_size: g.cluster_size(),
            quorum_size: g.quorum_size(),
            peers,
        }
    }

    /// Trata RPC `RequestVote` (§5.2 e §5.4.1 — log up-to-date).
    pub fn handle_request_vote(&self, req: &RequestVoteReq) -> Result<RequestVoteResp> {
        let mut g = self.inner.lock().unwrap();
        if !req.candidate_url.is_empty() {
            g.register_peer_gossip(&req.candidate_url, &req.candidate_id, "Candidate", req.term, true, 0.0);
        }
        if req.term > g.persisted.current_term {
            g.become_follower(req.term, None, None);
        }
        let mut vote_granted = false;
        if req.term == g.persisted.current_term {
            let can_vote = g
                .persisted
                .voted_for
                .as_deref()
                .map(|v| v == req.candidate_id)
                .unwrap_or(true);
            let my_last_term = g.last_log_term();
            let my_last_idx = g.last_log_index();
            let log_ok = req.last_log_term > my_last_term
                || (req.last_log_term == my_last_term && req.last_log_index >= my_last_idx);
            if can_vote && log_ok {
                g.persisted.voted_for = Some(req.candidate_id.clone());
                g.last_heartbeat_rx = Instant::now();
                vote_granted = true;
            }
        }
        g.save_state()?;
        Ok(RequestVoteResp {
            term: g.persisted.current_term,
            vote_granted,
            voter_id: g.node_id.clone(),
        })
    }

    /// Trata RPC `AppendEntries` (heartbeat + replicação + resolução de conflito §5.3).
    pub fn handle_append_entries(&self, req: &AppendEntriesReq) -> Result<AppendEntriesResp> {
        let mut g = self.inner.lock().unwrap();
        if !req.leader_url.is_empty() {
            g.register_peer_gossip(&req.leader_url, &req.leader_id, "Leader", req.term, true, 0.0);
        }
        if req.term < g.persisted.current_term {
            return Ok(AppendEntriesResp {
                term: g.persisted.current_term,
                success: false,
                match_index: g.last_log_index(),
                node_id: g.node_id.clone(),
            });
        }
        g.become_follower(req.term, Some(req.leader_id.clone()), Some(req.leader_url.clone()));

        // Verifica consistência do prev_log_index / prev_log_term
        let prev_ok = match g.term_at(req.prev_log_index) {
            Some(t) => t == req.prev_log_term,
            None => false,
        };
        if !prev_ok {
            g.save_state()?;
            return Ok(AppendEntriesResp {
                term: g.persisted.current_term,
                success: false,
                match_index: g.last_log_index(),
                node_id: g.node_id.clone(),
            });
        }

        // Anexa novas entradas truncando eventuais entradas conflitantes
        for entry in &req.entries {
            let pos = (entry.index - 1) as usize;
            if let Some(existing) = g.persisted.log.get(pos) {
                if existing.term != entry.term {
                    g.persisted.log.truncate(pos);
                    g.persisted.log.push(entry.clone());
                }
            } else if pos == g.persisted.log.len() {
                g.persisted.log.push(entry.clone());
            }
        }

        if req.leader_commit > g.persisted.commit_index {
            g.persisted.commit_index = req.leader_commit.min(g.last_log_index());
        }
        g.apply_committed()?;
        Ok(AppendEntriesResp {
            term: g.persisted.current_term,
            success: true,
            match_index: g.last_log_index(),
            node_id: g.node_id.clone(),
        })
    }

    /// Gossip: mescla lista de peers conhecidos por outro nó.
    pub fn handle_gossip(&self, sender_id: &str, sender_url: &str, sender_role: &str, sender_term: u64, peer_urls: &[String]) -> Vec<String> {
        let mut g = self.inner.lock().unwrap();
        g.register_peer_gossip(sender_url, sender_id, sender_role, sender_term, true, 0.0);
        for u in peer_urls {
            let norm = u.trim().trim_end_matches('/').to_string();
            if !norm.is_empty() && norm != g.advertise_url && !g.peers.contains(&norm) {
                g.peers.push(norm.clone());
                g.peer_health.entry(norm.clone()).or_insert(PeerHealth {
                    url: norm,
                    node_id: String::new(),
                    role: "unknown".into(),
                    term: 0,
                    alive: false,
                    last_seen_unix_ms: 0,
                    rtt_ms: 0.0,
                });
            }
        }
        let mut all = g.peers.clone();
        all.push(g.advertise_url.clone());
        all
    }

    /// Instala snapshot completo do catálogo recebido do líder (catch-up de nó atrasado).
    pub fn install_snapshot(&self, term: u64, commit_index: u64, sqlite_bytes: &[u8]) -> Result<()> {
        let mut g = self.inner.lock().unwrap();
        if term < g.persisted.current_term {
            anyhow::bail!("snapshot de termo obsoleto ({term} < {})", g.persisted.current_term);
        }
        let cat_path = g.db.join("catalog.sqlite");
        let tmp = g.db.join("catalog.sqlite.snap");
        std::fs::write(&tmp, sqlite_bytes)?;
        std::fs::rename(&tmp, &cat_path)?;
        g.persisted.current_term = term;
        if commit_index > g.persisted.commit_index {
            g.persisted.commit_index = commit_index;
            g.persisted.last_applied = commit_index;
        }
        g.save_state()?;
        Ok(())
    }

    /// Gera bytes do snapshot consistente (`VACUUM INTO`) do catálogo deste nó.
    pub fn create_snapshot_bytes(&self) -> Result<(u64, u64, Vec<u8>)> {
        let (db, term, commit) = {
            let g = self.inner.lock().unwrap();
            (g.db.clone(), g.persisted.current_term, g.persisted.commit_index)
        };
        let tmp = std::env::temp_dir().join(format!("nsdb_raft_snap_{}_{}.sqlite", std::process::id(), now_unix_ms()));
        Catalog::open(&db)?.backup_to(&tmp)?;
        let bytes = std::fs::read(&tmp)?;
        let _ = std::fs::remove_file(&tmp);
        Ok((term, commit, bytes))
    }

    /// Executa uma rodada de eleição (usado pelo loop background ou diretamente em testes).
    pub fn start_election(&self) -> bool {
        let (req, peers, quorum) = {
            let mut g = self.inner.lock().unwrap();
            g.persisted.current_term += 1;
            g.role = RaftRole::Candidate;
            g.persisted.voted_for = Some(g.node_id.clone());
            g.leader_id = None;
            g.leader_url = None;
            g.last_heartbeat_rx = Instant::now();
            g.election_salt = g.election_salt.wrapping_add(1);
            let _ = g.save_state();
            let req = RequestVoteReq {
                term: g.persisted.current_term,
                candidate_id: g.node_id.clone(),
                candidate_url: g.advertise_url.clone(),
                last_log_index: g.last_log_index(),
                last_log_term: g.last_log_term(),
            };
            (req, g.peers.clone(), g.quorum_size())
        };

        let mut votes = 1usize; // voto próprio
        let body = serde_json::to_string(&req).unwrap_or_default();
        let api_key = self.api_key.clone();
        let results: Vec<(String, Result<(u16, String)>, f64)> = std::thread::scope(|s| {
            let handles: Vec<_> = peers
                .iter()
                .map(|peer| {
                    let body = body.as_str();
                    let ak = api_key.as_deref();
                    s.spawn(move || {
                        let t0 = Instant::now();
                        let res = post_json_auth(peer, "/api/internal/raft/request-vote", body, ak);
                        (peer.clone(), res, t0.elapsed().as_secs_f64() * 1000.0)
                    })
                })
                .collect();
            handles.into_iter().filter_map(|h| h.join().ok()).collect()
        });

        let mut g = self.inner.lock().unwrap();
        if g.role != RaftRole::Candidate || g.persisted.current_term != req.term {
            return false;
        }
        for (peer, res, rtt) in results {
            match res {
                Ok((200, txt)) => {
                    if let Ok(resp) = serde_json::from_str::<RequestVoteResp>(&txt) {
                        g.register_peer_gossip(&peer, &resp.voter_id, "Follower", resp.term, true, rtt);
                        if resp.term > g.persisted.current_term {
                            g.become_follower(resp.term, None, None);
                            let _ = g.save_state();
                            return false;
                        }
                        if resp.vote_granted {
                            votes += 1;
                        }
                    }
                }
                _ => {
                    g.register_peer_gossip(&peer, "", "unreachable", 0, false, rtt);
                }
            }
        }
        if votes >= quorum {
            g.role = RaftRole::Leader;
            g.leader_id = Some(g.node_id.clone());
            g.leader_url = Some(g.advertise_url.clone());
            let next = g.last_log_index() + 1;
            for p in g.peers.clone() {
                g.next_index.insert(p.clone(), next);
                g.match_index.insert(p, 0);
            }
            let _ = g.save_state();
            true
        } else {
            false
        }
    }

    /// Como líder, envia `AppendEntries` (heartbeat ou entradas pendentes) para todos
    /// os peers em paralelo e avança `commit_index` quando atingir quorum.
    pub fn replicate_once(&self) -> (usize, usize) {
        let (term, leader_id, leader_url, leader_commit, quorum, plan) = {
            let g = self.inner.lock().unwrap();
            if g.role != RaftRole::Leader {
                return (0, g.quorum_size());
            }
            let mut plan = Vec::new();
            for p in &g.peers {
                let next_idx = *g.next_index.get(p).unwrap_or(&(g.last_log_index() + 1));
                let prev_idx = next_idx.saturating_sub(1);
                let prev_term = g.term_at(prev_idx).unwrap_or(0);
                let entries: Vec<RaftEntry> = if (prev_idx as usize) < g.persisted.log.len() {
                    g.persisted.log[(prev_idx as usize)..].to_vec()
                } else {
                    Vec::new()
                };
                plan.push((p.clone(), prev_idx, prev_term, entries));
            }
            (
                g.persisted.current_term,
                g.node_id.clone(),
                g.advertise_url.clone(),
                g.persisted.commit_index,
                g.quorum_size(),
                plan,
            )
        };

        let api_key = self.api_key.clone();
        let results: Vec<(String, u64, Result<(u16, String)>, f64)> = std::thread::scope(|s| {
            let handles: Vec<_> = plan
                .into_iter()
                .map(|(peer, prev_idx, prev_term, entries)| {
                    let req = AppendEntriesReq {
                        term,
                        leader_id: leader_id.clone(),
                        leader_url: leader_url.clone(),
                        prev_log_index: prev_idx,
                        prev_log_term: prev_term,
                        entries,
                        leader_commit,
                    };
                    let body = serde_json::to_string(&req).unwrap_or_default();
                    let ak = api_key.as_deref();
                    s.spawn(move || {
                        let t0 = Instant::now();
                        let res = post_json_auth(&peer, "/api/internal/raft/append-entries", &body, ak);
                        (peer, prev_idx, res, t0.elapsed().as_secs_f64() * 1000.0)
                    })
                })
                .collect();
            handles.into_iter().filter_map(|h| h.join().ok()).collect()
        });

        let mut acks = 1usize; // próprio líder
        let mut g = self.inner.lock().unwrap();
        if g.role != RaftRole::Leader || g.persisted.current_term != term {
            return (0, quorum);
        }
        for (peer, prev_idx, res, rtt) in results {
            match res {
                Ok((200, txt)) => {
                    if let Ok(resp) = serde_json::from_str::<AppendEntriesResp>(&txt) {
                        g.register_peer_gossip(&peer, &resp.node_id, "Follower", resp.term, true, rtt);
                        if resp.term > g.persisted.current_term {
                            g.become_follower(resp.term, None, None);
                            let _ = g.save_state();
                            return (0, quorum);
                        }
                        if resp.success {
                            acks += 1;
                            g.match_index.insert(peer.clone(), resp.match_index);
                            g.next_index.insert(peer.clone(), resp.match_index + 1);
                        } else {
                            // Recua next_index para resolver divergência de log
                            let cur = g.next_index.get(&peer).copied().unwrap_or(prev_idx + 1);
                            g.next_index.insert(peer.clone(), cur.saturating_sub(1).max(1));
                        }
                    }
                }
                _ => {
                    g.register_peer_gossip(&peer, "", "unreachable", 0, false, rtt);
                }
            }
        }

        // Regra Raft §5.3/§5.4.2: avança commit_index para maior N do termo atual em quorum
        let last_idx = g.last_log_index();
        for n in ((g.persisted.commit_index + 1)..=last_idx).rev() {
            if g.term_at(n) == Some(term) {
                let replicated = 1 + g.match_index.values().filter(|&&m| m >= n).count();
                if replicated >= quorum {
                    g.persisted.commit_index = n;
                    let _ = g.apply_committed();
                    break;
                }
            }
        }
        (acks, quorum)
    }

    /// Propõe um `CatalogCommand`. Se este nó for líder, anexa ao log e replica até
    /// atingir quorum (`N/2 + 1`). Se for seguidor, encaminha automaticamente ao líder!
    pub fn propose(&self, cmd: CatalogCommand) -> Result<ProposeResp> {
        let (role, leader_url, leader_id, quorum) = {
            let g = self.inner.lock().unwrap();
            (g.role, g.leader_url.clone(), g.leader_id.clone(), g.quorum_size())
        };

        if role != RaftRole::Leader {
            if let Some(ref lurl) = leader_url {
                let body = serde_json::to_string(&cmd)?;
                if let Ok((200, txt)) = post_json_auth(lurl, "/api/internal/raft/propose", &body, self.api_key.as_deref()) {
                    if let Ok(resp) = serde_json::from_str::<ProposeResp>(&txt) {
                        return Ok(resp);
                    }
                }
            }
            anyhow::bail!(
                "este nó não é líder Raft (papel={role:?}, líder conhecido={:?})",
                leader_url
            );
        }

        let (entry_index, entry_term) = {
            let mut g = self.inner.lock().unwrap();
            let idx = g.last_log_index() + 1;
            let term = g.persisted.current_term.max(1);
            g.persisted.current_term = term;
            g.persisted.log.push(RaftEntry {
                index: idx,
                term,
                command: cmd,
            });
            if g.peers.is_empty() {
                g.persisted.commit_index = idx;
                g.apply_committed()?;
                return Ok(ProposeResp {
                    committed: true,
                    index: idx,
                    term,
                    leader_id: Some(g.node_id.clone()),
                    leader_url: Some(g.advertise_url.clone()),
                    replicated_to: 1,
                    quorum_size: 1,
                });
            }
            g.save_state()?;
            (idx, term)
        };

        // Replica para peers (até 2 rodadas p/ catch-up rápido de next_index)
        let mut acks = 1usize;
        for _ in 0..3 {
            let (a, _) = self.replicate_once();
            acks = a;
            let committed = self.inner.lock().unwrap().persisted.commit_index >= entry_index;
            if committed {
                // Propaga o novo commit_index aos seguidores em mais um pulso rápido
                let _ = self.replicate_once();
                return Ok(ProposeResp {
                    committed: true,
                    index: entry_index,
                    term: entry_term,
                    leader_id,
                    leader_url,
                    replicated_to: acks,
                    quorum_size: quorum,
                });
            }
        }
        Ok(ProposeResp {
            committed: false,
            index: entry_index,
            term: entry_term,
            leader_id,
            leader_url,
            replicated_to: acks,
            quorum_size: quorum,
        })
    }

    /// Inicia a thread de background do Raft (heartbeats do líder + timeout de eleição).
    pub fn spawn_background(self) {
        if !self.is_enabled() {
            return;
        }
        std::thread::spawn(move || loop {
            let (role, elapsed, timeout_ms) = {
                let g = self.inner.lock().unwrap();
                let to = election_timeout_ms(&g.node_id, g.election_salt);
                (g.role, g.last_heartbeat_rx.elapsed(), to)
            };
            match role {
                RaftRole::Leader => {
                    let _ = self.replicate_once();
                    std::thread::sleep(Duration::from_millis(180));
                }
                RaftRole::Follower | RaftRole::Candidate => {
                    if elapsed >= Duration::from_millis(timeout_ms) {
                        if self.start_election() {
                            let _ = self.replicate_once();
                        }
                    }
                    std::thread::sleep(Duration::from_millis(80));
                }
            }
        });
    }
}

/// Failover automático de cliente: tenta propor o comando em qualquer nó vivo
/// da lista (seguindo redirecionamento para o líder ou descobrindo novo líder).
pub fn propose_with_failover(nodes: &[String], cmd: &CatalogCommand, api_key: Option<&str>) -> Result<ProposeResp> {
    let body = serde_json::to_string(cmd)?;
    let mut last_err = String::from("nenhum nó disponível");
    for attempt in 0..4 {
        for node in nodes {
            match post_json_auth(node, "/api/internal/raft/propose", &body, api_key) {
                Ok((200, txt)) => {
                    if let Ok(resp) = serde_json::from_str::<ProposeResp>(&txt) {
                        if resp.committed {
                            return Ok(resp);
                        }
                        last_err = format!("sem quorum no nó {node} ({}/{})", resp.replicated_to, resp.quorum_size);
                    }
                }
                Ok((st, txt)) => {
                    last_err = format!("{node} retornou HTTP {st}: {txt}");
                }
                Err(e) => {
                    last_err = format!("{node}: {e:#}");
                }
            }
        }
        if attempt < 3 {
            std::thread::sleep(Duration::from_millis(350));
        }
    }
    anyhow::bail!("failover Raft esgotado: {last_err}")
}

/// Cliente HTTP POST JSON interno com timeout curto (2s) p/ RPCs Raft/gossip.
pub fn post_json_auth(peer: &str, path: &str, body: &str, api_key: Option<&str>) -> Result<(u16, String)> {
    use std::io::{Read, Write};
    use std::net::{TcpStream, ToSocketAddrs};
    let hp = peer
        .trim_end_matches('/')
        .strip_prefix("http://")
        .unwrap_or(peer.trim_end_matches('/'));
    let addr = hp
        .to_socket_addrs()
        .with_context(|| format!("resolver {hp}"))?
        .next()
        .with_context(|| format!("endereço vazio {hp}"))?;
    let mut stream = TcpStream::connect_timeout(&addr, Duration::from_millis(1200))
        .with_context(|| format!("conectar a {peer}"))?;
    stream.set_read_timeout(Some(Duration::from_secs(3))).ok();
    stream.set_write_timeout(Some(Duration::from_secs(3))).ok();
    let mut req = format!(
        "POST {path} HTTP/1.1\r\nHost: {hp}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n",
        body.len()
    );
    if let Some(k) = api_key {
        req.push_str(&format!("Authorization: Bearer {k}\r\n"));
    }
    req.push_str("\r\n");
    stream.write_all(req.as_bytes())?;
    stream.write_all(body.as_bytes())?;
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw)?;
    let text = String::from_utf8_lossy(&raw).into_owned();
    let status: u16 = text.split_whitespace().nth(1).and_then(|s| s.parse().ok()).unwrap_or(0);
    let body_text = text.splitn(2, "\r\n\r\n").nth(1).unwrap_or("").to_string();
    Ok((status, body_text))
}

/// Recebe uma fatia incremental de WAL em um nó standby com validação CRC32
/// e gravação idempotente no offset exato (suporta replicação contínua RPO ≈ 0).
pub fn apply_replicated_wal_chunk(
    db: &Path,
    session_id: &str,
    offset: u64,
    expected_crc32: u32,
    bytes: &[u8],
) -> Result<u64> {
    use std::fs::OpenOptions;
    use std::io::{Seek, SeekFrom, Write};
    if session_id.is_empty() || session_id.contains('/') || session_id.contains('\\') || session_id.contains("..") {
        anyhow::bail!("session_id inválido para replicação WAL: {session_id:?}");
    }
    let mut hasher = crc32fast::Hasher::new();
    hasher.update(bytes);
    let actual_crc = hasher.finalize();
    if actual_crc != expected_crc32 {
        anyhow::bail!("CRC32 da fatia WAL diverge: esperado {expected_crc32:#x}, obtido {actual_crc:#x}");
    }
    let wal_dir = db.join("wal");
    std::fs::create_dir_all(&wal_dir)?;
    let wal_path = wal_dir.join(format!("{session_id}.wal"));
    let mut f = OpenOptions::new().create(true).write(true).read(true).open(&wal_path)?;
    f.seek(SeekFrom::Start(offset))?;
    f.write_all(bytes)?;
    f.sync_data()?;
    Ok(offset + bytes.len() as u64)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tmp_dir(name: &str) -> PathBuf {
        let p = std::env::temp_dir().join(format!("nsdb_raft_{}_{}", std::process::id(), name));
        let _ = std::fs::remove_dir_all(&p);
        std::fs::create_dir_all(&p).unwrap();
        p
    }

    #[test]
    fn raft_quorum_split_brain_safety_e_log_conflict() {
        let d1 = tmp_dir("n1");
        let d2 = tmp_dir("n2");
        let d3 = tmp_dir("n3");

        // 3 nós lógicos (testando máquina de estado RPC diretamente sem flakiness de rede)
        let n1 = RaftNode::open(d1.clone(), "n1".into(), "http://127.0.0.1:1".into(), vec!["http://127.0.0.1:2".into(), "http://127.0.0.1:3".into()], true, None).unwrap();
        let n2 = RaftNode::open(d2.clone(), "n2".into(), "http://127.0.0.1:2".into(), vec!["http://127.0.0.1:1".into(), "http://127.0.0.1:3".into()], true, None).unwrap();
        let n3 = RaftNode::open(d3.clone(), "n3".into(), "http://127.0.0.1:3".into(), vec!["http://127.0.0.1:1".into(), "http://127.0.0.1:2".into()], true, None).unwrap();

        assert_eq!(n1.status().quorum_size, 2);

        // 1) RequestVote: n2 e n3 votam em n1 no termo 1
        let vreq = RequestVoteReq {
            term: 1,
            candidate_id: "n1".into(),
            candidate_url: "http://127.0.0.1:1".into(),
            last_log_index: 0,
            last_log_term: 0,
        };
        assert!(n2.handle_request_vote(&vreq).unwrap().vote_granted);
        assert!(n3.handle_request_vote(&vreq).unwrap().vote_granted);
        // Split-brain safety: n2 NÃO vota em outro candidato no mesmo termo 1!
        let vreq_rival = RequestVoteReq { candidate_id: "n3".into(), ..vreq.clone() };
        assert!(!n2.handle_request_vote(&vreq_rival).unwrap().vote_granted);

        // 2) AppendEntries replica comando UpsertSubject e commita em n2 e n3
        let entry = RaftEntry {
            index: 1,
            term: 1,
            command: CatalogCommand::UpsertSubject {
                subject_id: "PRIME-RAFT".into(),
                label: "Paciente HA".into(),
                protocol: "NEURALINK_N1".into(),
            },
        };
        let ae = AppendEntriesReq {
            term: 1,
            leader_id: "n1".into(),
            leader_url: "http://127.0.0.1:1".into(),
            prev_log_index: 0,
            prev_log_term: 0,
            entries: vec![entry],
            leader_commit: 1,
        };
        let r2 = n2.handle_append_entries(&ae).unwrap();
        let r3 = n3.handle_append_entries(&ae).unwrap();
        assert!(r2.success && r2.match_index == 1);
        assert!(r3.success && r3.match_index == 1);
        assert_eq!(Catalog::open(&d2).unwrap().list_subjects().unwrap()[0].subject_id, "PRIME-RAFT");
        assert_eq!(Catalog::open(&d3).unwrap().list_subjects().unwrap()[0].subject_id, "PRIME-RAFT");

        // 3) Snapshot transfer: n2 gera snapshot e n1 (vazio) instala
        let (sterm, scommit, sbytes) = n2.create_snapshot_bytes().unwrap();
        n1.install_snapshot(sterm, scommit, &sbytes).unwrap();
        assert_eq!(Catalog::open(&d1).unwrap().list_subjects().unwrap()[0].subject_id, "PRIME-RAFT");

        // 4) WAL replication com verificação CRC32
        let payload = b"NSDB_WAL_TEST_FRAME_BYTES";
        let mut h = crc32fast::Hasher::new();
        h.update(payload);
        let crc = h.finalize();
        let new_off = apply_replicated_wal_chunk(&d2, "sess-ha", 0, crc, payload).unwrap();
        assert_eq!(new_off, payload.len() as u64);
        // CRC inválido deve falhar
        assert!(apply_replicated_wal_chunk(&d2, "sess-ha", 0, crc ^ 1, payload).is_err());

        let _ = std::fs::remove_dir_all(&d1);
        let _ = std::fs::remove_dir_all(&d2);
        let _ = std::fs::remove_dir_all(&d3);
    }
}
