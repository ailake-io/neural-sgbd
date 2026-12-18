//! Servidor HTTP mínimo (std apenas) + SPA embutida — ADR-0006.
//! Bind em 127.0.0.1 (uso local). API JSON consome `crate::service`,
//! a mesma camada da CLI: zero lógica duplicada, zero mock.

use crate::service;
use anyhow::{Context, Result};
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::thread;

const INDEX_HTML: &str = include_str!("index.html");

#[derive(Debug, Deserialize, Default)]
struct IngestBody {
    session_id: Option<String>,
    subject_id: Option<String>,
    channels: Option<usize>,
    sample_rate_hz: Option<usize>,
    seconds: Option<usize>,
}

#[derive(Debug, Deserialize)]
struct AssessBody {
    subject_id: String,
    scale: String,
    score: Option<f64>,
}

fn url_decode(s: &str) -> String {
    let mut out = Vec::new();
    let b = s.as_bytes();
    let mut i = 0;
    while i < b.len() {
        match b[i] {
            b'+' => { out.push(b' '); i += 1; }
            b'%' if i + 2 < b.len() => {
                let hex = std::str::from_utf8(&b[i + 1..i + 3]).unwrap_or("zz");
                if let Ok(v) = u8::from_str_radix(hex, 16) { out.push(v); } else { out.push(b'%'); }
                i += 3;
            }
            c => { out.push(c); i += 1; }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn parse_query(qs: &str) -> HashMap<String, String> {
    qs.split('&').filter(|p| !p.is_empty()).filter_map(|p| {
        let (k, v) = p.split_once('=').unwrap_or((p, ""));
        Some((url_decode(k), url_decode(v)))
    }).collect()
}

fn q<'a>(params: &'a HashMap<String, String>, key: &str, default: &'a str) -> &'a str {
    params.get(key).map(|s| s.as_str()).unwrap_or(default)
}

fn respond(stream: &mut TcpStream, status: u16, content_type: &str, body: &[u8]) -> Result<()> {
    let reason = match status { 200 => "OK", 400 => "Bad Request", 404 => "Not Found", 500 => "Internal Server Error", _ => "OK" };
    let head = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nAccess-Control-Allow-Origin: *\r\nAccess-Control-Allow-Methods: GET,POST,OPTIONS\r\nAccess-Control-Allow-Headers: Content-Type\r\nConnection: close\r\n\r\n",
        body.len()
    );
    stream.write_all(head.as_bytes())?;
    stream.write_all(body)?;
    stream.flush()?;
    Ok(())
}

/// SSE contínuo: emite os últimos frames e depois cada frame novo do WAL
/// da sessão (poll 200ms). Encerra quando o cliente desconecta.
fn stream_tail_sse(db: &PathBuf, params: &HashMap<String, String>, stream: &mut TcpStream) {
    let session = q(params, "session", "").to_string();
    let head = "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nCache-Control: no-cache\r\nConnection: keep-alive\r\nAccess-Control-Allow-Origin: *\r\n\r\n";
    if stream.write_all(head.as_bytes()).is_err() {
        return;
    }
    let mut last_seq: i64 = -1;
    let mut last_ping = std::time::Instant::now();
    loop {
        match service::tail_frames(db, &session, 50) {
            Ok(frames) => {
                for f in &frames {
                    if f.seq as i64 > last_seq {
                        last_seq = f.seq as i64;
                        let line = format!("data: {}\n\n", serde_json::to_string(f).unwrap_or_default());
                        if stream.write_all(line.as_bytes()).is_err() || stream.flush().is_err() {
                            return;
                        }
                    }
                }
            }
            Err(_) => {
                // WAL ainda inexistente (sessão não iniciada): aguarda e tenta de novo
            }
        }
        if last_ping.elapsed() >= std::time::Duration::from_secs(5) {
            last_ping = std::time::Instant::now();
            if stream.write_all(b": ping\n\n").is_err() {
                return;
            }
            let _ = stream.flush();
        }
        std::thread::sleep(std::time::Duration::from_millis(200));
    }
}

fn json_response(stream: &mut TcpStream, status: u16, value: &Value) -> Result<()> {
    let body = serde_json::to_vec(value).unwrap_or_default();
    respond(stream, status, "application/json; charset=utf-8", &body)
}

#[derive(Debug, Clone)]
pub struct ServerState {
    pub db: PathBuf,
    pub node_id: String,
    pub peers: Vec<String>,
}

fn handle(state: ServerState, mut stream: TcpStream) -> Result<()> {
    let db = state.db.clone();
    let peers = state.peers.clone();
    let node_id = state.node_id.clone();
    let mut buf = [0u8; 65536];
    let n = stream.read(&mut buf)?;
    if n == 0 { return Ok(()); }
    let raw = String::from_utf8_lossy(&buf[..n]).into_owned();
    let mut parts = raw.splitn(2, "\r\n\r\n");
    let head = parts.next().unwrap_or("");
    let mut body = parts.next().unwrap_or("").to_string();
    // body pode continuar além do primeiro read em requisições maiores
    let content_length: usize = head.lines()
        .find_map(|l| l.to_ascii_lowercase().starts_with("content-length:").then(|| l.split(':').nth(1).map(|v| v.trim().parse().unwrap_or(0))))
        .flatten().unwrap_or(0);
    while body.len() < content_length {
        let mut more = [0u8; 8192];
        match stream.read(&mut more) {
            Ok(0) => break,
            Ok(k) => body.push_str(&String::from_utf8_lossy(&more[..k])),
            Err(_) => break,
        }
    }
    let mut first = head.lines().next().unwrap_or("").split_whitespace();
    let method = first.next().unwrap_or("GET");
    let target = first.next().unwrap_or("/");
    let (path, query) = target.split_once('?').unwrap_or((target, ""));
    let params = parse_query(query);

    if method == "OPTIONS" {
        return respond(&mut stream, 200, "text/plain", b"");
    }
    // Streaming subscribe (SSE): frames novos do WAL assim que são gravados.
    if method == "GET" && path == "/api/stream/tail" {
        stream_tail_sse(&db, &params, &mut stream);
        return Ok(());
    }
    let result: Result<Value> = (|| {
        match (method, path) {
            ("GET", "/") => {
                // tratado fora do closure (não é JSON)
                Ok(json!({"__html": true}))
            }
            ("GET", "/api/status") => {
                let mut v = serde_json::to_value(service::status(&db)?)?;
                if let Some(o) = v.as_object_mut() {
                    o.insert("node_id".into(), json!(node_id));
                    o.insert("peers".into(), json!(peers));
                }
                Ok(v)
            }
            ("GET", "/api/internal/segment-file") => {
                let session = q(&params, "session", "");
                let seq: u64 = q(&params, "seq", "0").parse().unwrap_or(0);
                let (file_name, bytes) = service::segment_bytes(&db, session, seq)?;
                Ok(json!({"file_name": file_name, "data_b64": b64_encode(&bytes)}))
            }
            ("POST", "/api/internal/replicate-segment") => {
                let b: Value = serde_json::from_str(&body).context("JSON inválido em replicate-segment")?;
                let file_name = b["file_name"].as_str().unwrap_or("");
                let session = b["session_id"].as_str().unwrap_or("");
                let subject = b["subject_id"].as_str().unwrap_or("cluster");
                let protocol = b["protocol"].as_str().unwrap_or("CLUSTER_REPLICA");
                let data = b64_decode(b["data_b64"].as_str().unwrap_or(""))?;
                service::import_segment_bytes(&db, file_name, &data, session, subject, protocol)?;
                Ok(json!({"ok": true}))
            }
            ("GET", "/api/sessions") => {
                let catalog = neuralsgbd_catalog::Catalog::open(&db)?;
                let subjects = catalog.list_subjects()?;
                let sessions = catalog.list_sessions()?;
                let assessments = catalog.list_assessments(None)?;
                Ok(json!({"subjects": subjects, "sessions": sessions, "assessments": assessments}))
            }
            ("GET", "/api/segments") => {
                let session = params.get("session").map(|s| s.as_str());
                Ok(serde_json::to_value(service::segments_with_quality(&db, session)?)?)
            }
            ("GET", "/api/signal") => {
                let session = q(&params, "session", "");
                let seq: u64 = q(&params, "seq", "0").parse().unwrap_or(0);
                let channel: usize = q(&params, "channel", "0").parse().unwrap_or(0);
                let max_points: usize = q(&params, "max_points", "1200").parse().unwrap_or(1200);
                Ok(serde_json::to_value(service::signal_view(&db, session, seq, Some(channel), None, max_points)?)?)
            }
            ("GET", "/api/windows") => {
                let session = q(&params, "session", "");
                let dur: f64 = q(&params, "duration_s", "1").parse().unwrap_or(1.0);
                let step: f64 = q(&params, "step_s", "1").parse().unwrap_or(1.0);
                let clip: f64 = q(&params, "max_clipping", "0.01").parse().unwrap_or(0.01);
                if params.contains_key("peers") && !peers.is_empty() {
                    Ok(serde_json::to_value(cluster_query_windows(&db, &peers, session, dur, step, clip)?)?)
                } else {
                    Ok(serde_json::to_value(service::query_windows(&db, session, dur, step, clip)?)?)
                }
            }
            ("POST", "/api/ingest-synthetic") => {
                let b: IngestBody = serde_json::from_str(&body).unwrap_or_default();
                let mut opts = service::IngestOpts::default();
                if let Some(v) = b.session_id { opts.session_id = v; }
                if let Some(v) = b.subject_id { opts.subject_id = v; }
                if let Some(v) = b.channels { opts.channels = v.clamp(1, 4096); }
                if let Some(v) = b.sample_rate_hz { opts.sample_rate_hz = v.clamp(1, 1_000_000); }
                if let Some(v) = b.seconds { opts.seconds = v.clamp(1, 3600); }
                let report = service::ingest_synthetic(&db, &opts)?;
                if !peers.is_empty() {
                    let (sess, subj, proto) = (report.session_id.clone(), report.subject_id.clone(), opts.protocol.clone());
                    let _ = replicate_segments(&db, &sess, &subj, &proto, &peers);
                }
                Ok(serde_json::to_value(report)?)
            }
            ("POST", "/api/assessments") => {
                let b: AssessBody = serde_json::from_str(&body)
                    .context("JSON inválido em /api/assessments")?;
                let catalog = neuralsgbd_catalog::Catalog::open(&db)?;
                catalog.upsert_subject(&b.subject_id, &b.subject_id, "")?;
                let id = format!("as-{}-{}", b.subject_id, std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH).map(|d| d.as_nanos()).unwrap_or(0));
                catalog.add_assessment(&neuralsgbd_catalog::Assessment {
                    assessment_id: id, subject_id: b.subject_id, scale: b.scale,
                    score: b.score, assessed_at: String::new(), metadata_json: "{}".into(),
                })?;
                Ok(json!({"ok": true}))
            }
            _ => Ok(json!({"error": format!("rota não encontrada: {method} {path}")})),
        }
    })();

    if path == "/" && method == "GET" {
        return respond(&mut stream, 200, "text/html; charset=utf-8", INDEX_HTML.as_bytes());
    }
    match result {
        Ok(v) => {
            if path.starts_with("/api/") && v.get("error").is_some() {
                json_response(&mut stream, 404, &v)
            } else {
                json_response(&mut stream, 200, &v)
            }
        }
        Err(e) => json_response(&mut stream, 500, &json!({"error": format!("{e:#}")})),
    }
}

pub fn serve(db: PathBuf, host: &str, port: u16, node_id: &str, peers: Vec<String>) -> Result<()> {
    // garante catálogo/diretórios mesmo num db vazio
    let _ = neuralsgbd_catalog::Catalog::open(&db);
    let state = ServerState { db: db.clone(), node_id: node_id.to_string(), peers: peers.clone() };
    let listener = TcpListener::bind((host, port))
        .with_context(|| format!("bind {host}:{port} (porta em uso?)"))?;
    println!("Neural-SGBD UI → http://{host}:{port}/  (db: {} · nó: {} · peers: {})  Ctrl+C para parar",
        db.display(), node_id, if peers.is_empty() { "nenhum".to_string() } else { peers.join(",") });
    for stream in listener.incoming() {
        match stream {
            Ok(s) => {
                let st = state.clone();
                thread::spawn(move || {
                    if let Err(e) = handle(st, s) {
                        eprintln!("web: {e:#}");
                    }
                });
            }
            Err(e) => eprintln!("web accept: {e}"),
        }
    }
    Ok(())
}

// ---------------- cliente HTTP interno / cluster ----------------

const B64: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

pub fn b64_encode(data: &[u8]) -> String {
    let mut out = String::with_capacity((data.len() + 2) / 3 * 4);
    for chunk in data.chunks(3) {
        let b = [chunk[0], *chunk.get(1).unwrap_or(&0), *chunk.get(2).unwrap_or(&0)];
        out.push(B64[(b[0] >> 2) as usize] as char);
        out.push(B64[(((b[0] & 3) << 4) | (b[1] >> 4)) as usize] as char);
        out.push(if chunk.len() > 1 { B64[(((b[1] & 15) << 2) | (b[2] >> 6)) as usize] as char } else { '=' });
        out.push(if chunk.len() > 2 { B64[(b[2] & 63) as usize] as char } else { '=' });
    }
    out
}

pub fn b64_decode(s: &str) -> Result<Vec<u8>> {
    let rev = |c: u8| -> Result<u8> {
        match c {
            b'A'..=b'Z' => Ok(c - b'A'),
            b'a'..=b'z' => Ok(c - b'a' + 26),
            b'0'..=b'9' => Ok(c - b'0' + 52),
            b'+' => Ok(62),
            b'/' => Ok(63),
            b'=' => Ok(0),
            _ => anyhow::bail!("base64 inválido"),
        }
    };
    let bytes: Vec<u8> = s.bytes().filter(|b| !b.is_ascii_whitespace()).collect();
    let mut out = Vec::with_capacity(bytes.len() / 4 * 3);
    for chunk in bytes.chunks(4) {
        if chunk.len() < 4 {
            anyhow::bail!("base64 truncado");
        }
        let v: Vec<u8> = chunk.iter().map(|&c| rev(c)).collect::<Result<Vec<u8>>>()?;
        out.push((v[0] << 2) | (v[1] >> 4));
        if chunk[2] != b'=' { out.push(((v[1] & 15) << 4) | (v[2] >> 2)); }
        if chunk[3] != b'=' { out.push(((v[2] & 3) << 6) | v[3]); }
    }
    Ok(out)
}

/// Cliente HTTP mínimo (só para peers do cluster): `peer` = `http://host:porta`.
pub fn http_request(peer: &str, method: &str, path: &str, body: Option<&str>) -> Result<(u16, String)> {
    use std::io::Read as _;
    let hp = peer.trim_end_matches('/').strip_prefix("http://").unwrap_or(peer.trim_end_matches('/'));
    let mut stream = TcpStream::connect(hp).with_context(|| format!("conectar ao peer {peer}"))?;
    stream.set_read_timeout(Some(std::time::Duration::from_secs(30))).ok();
    let mut req = format!("{method} {path} HTTP/1.1\r\nHost: {hp}\r\nConnection: close\r\n");
    if let Some(b) = body {
        req.push_str(&format!("Content-Type: application/json\r\nContent-Length: {}\r\n", b.len()));
    }
    req.push_str("\r\n");
    stream.write_all(req.as_bytes())?;
    if let Some(b) = body {
        stream.write_all(b.as_bytes())?;
    }
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw)?;
    let text = String::from_utf8_lossy(&raw).into_owned();
    let status: u16 = text.split_whitespace().nth(1).and_then(|s| s.parse().ok()).unwrap_or(0);
    let body_text = text.splitn(2, "\r\n\r\n").nth(1).unwrap_or("").to_string();
    Ok((status, body_text))
}

/// Replica todos os segmentos da sessão para cada peer (ADR-0007).
/// Retorna o nº de (segmento × peer) replicados.
pub fn replicate_segments(db: &PathBuf, session_id: &str, subject_id: &str, protocol: &str, peers: &[String]) -> Result<usize> {
    let catalog = neuralsgbd_catalog::Catalog::open(db)?;
    let segs = catalog.list_segments(Some(session_id))?;
    let mut count = 0usize;
    for seg in &segs {
        let bytes = std::fs::read(service::resolve_segment_path(db, &seg.path))?;
        let payload = json!({
            "file_name": seg.file_name, "session_id": session_id,
            "subject_id": subject_id, "protocol": protocol,
            "data_b64": b64_encode(&bytes),
        }).to_string();
        for peer in peers {
            // peer fora do ar NÃO derruba a operação já concluída localmente:
            // registra e segue (resync posterior via `nsdb replicate`).
            match http_request(peer, "POST", "/api/internal/replicate-segment", Some(&payload)) {
                Ok((200, _)) => count += 1,
                Ok((status, _)) => eprintln!("cluster: peer {peer} respondeu {status}"),
                Err(e) => eprintln!("cluster: peer {peer} indisponível ({e:#}) — resync com `nsdb replicate`"),
            }
        }
    }
    Ok(count)
}

/// Consulta fan-out: local + cada peer, mescladas e deduplicadas.
pub fn cluster_query_windows(
    db: &PathBuf,
    peers: &[String],
    session: &str,
    dur: f64,
    step: f64,
    clip: f64,
) -> Result<service::QueryWindowsResult> {
    let local = service::query_windows(db, session, dur, step, clip)?;
    let mut peer_results = Vec::new();
    for peer in peers {
        let path = format!("/api/windows?session={session}&duration_s={dur}&step_s={step}&max_clipping={clip}");
        match http_request(peer, "GET", &path, None) {
            Ok((200, body)) => {
                if let Ok(r) = serde_json::from_str::<service::QueryWindowsResult>(&body) {
                    peer_results.push(r);
                }
            }
            Ok((st, _)) => eprintln!("cluster: peer {peer} respondeu {st}"),
            Err(e) => eprintln!("cluster: peer {peer} indisponível: {e:#}"),
        }
    }
    Ok(service::merge_cluster_windows(local, &peer_results))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn b64_roundtrip() {
        for data in [&b""[..], b"f", b"fo", b"foo", b"foobarbaz", &[0u8, 255, 128, 7]] {
            assert_eq!(b64_decode(&b64_encode(data)).unwrap(), data);
        }
        assert_eq!(b64_encode(b"foo"), "Zm9v");
    }
}
