//! Servidor HTTP mínimo (std apenas) + SPA embutida — ADR-0006.
//! Bind em 127.0.0.1 (uso local). API JSON consome `crate::service`,
//! a mesma camada da CLI: zero lógica duplicada, zero mock.

use crate::service;
use neuralsgbd_storage::SegmentReader;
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

/// SHA-1 puro (RFC 3174) usado exclusivamente no handshake WebSocket RFC 6455.
fn sha1(data: &[u8]) -> [u8; 20] {
    let mut h0: u32 = 0x6745_2301;
    let mut h1: u32 = 0xEFCD_AB89;
    let mut h2: u32 = 0x98BA_DCFE;
    let mut h3: u32 = 0x1032_5476;
    let mut h4: u32 = 0xC3D2_E1F0;

    let bit_len = (data.len() as u64) * 8;
    let mut msg = data.to_vec();
    msg.push(0x80);
    while (msg.len() % 64) != 56 {
        msg.push(0);
    }
    msg.extend_from_slice(&bit_len.to_be_bytes());

    for chunk in msg.chunks_exact(64) {
        let mut w = [0u32; 80];
        for i in 0..16 {
            w[i] = u32::from_be_bytes(chunk[i * 4..i * 4 + 4].try_into().unwrap());
        }
        for i in 16..80 {
            w[i] = (w[i - 3] ^ w[i - 8] ^ w[i - 14] ^ w[i - 16]).rotate_left(1);
        }
        let (mut a, mut b, mut c, mut d, mut e) = (h0, h1, h2, h3, h4);
        for (i, &wi) in w.iter().enumerate() {
            let (f, k) = match i {
                0..=19 => ((b & c) | ((!b) & d), 0x5A82_7999u32),
                20..=39 => (b ^ c ^ d, 0x6ED9_EBA1u32),
                40..=59 => ((b & c) | (b & d) | (c & d), 0x8F1B_BCDC),
                _ => (b ^ c ^ d, 0xCA62_C1D6),
            };
            let temp = a
                .rotate_left(5)
                .wrapping_add(f)
                .wrapping_add(e)
                .wrapping_add(k)
                .wrapping_add(wi);
            e = d;
            d = c;
            c = b.rotate_left(30);
            b = a;
            a = temp;
        }
        h0 = h0.wrapping_add(a);
        h1 = h1.wrapping_add(b);
        h2 = h2.wrapping_add(c);
        h3 = h3.wrapping_add(d);
        h4 = h4.wrapping_add(e);
    }
    let mut out = [0u8; 20];
    for (i, &h) in [h0, h1, h2, h3, h4].iter().enumerate() {
        out[i * 4..i * 4 + 4].copy_from_slice(&h.to_be_bytes());
    }
    out
}

pub fn ws_accept_key(sec_key: &str) -> String {
    let combined = format!("{}258EAFA5-E914-47DA-95CA-C5AB0DC85B11", sec_key.trim());
    b64_encode(&sha1(combined.as_bytes()))
}

fn ws_send_frame(stream: &mut TcpStream, opcode: u8, payload: &[u8]) -> std::io::Result<()> {
    let mut hdr = Vec::with_capacity(10);
    hdr.push(0x80 | (opcode & 0x0F));
    let len = payload.len();
    if len < 126 {
        hdr.push(len as u8);
    } else if len <= 65535 {
        hdr.push(126);
        hdr.extend_from_slice(&(len as u16).to_be_bytes());
    } else {
        hdr.push(127);
        hdr.extend_from_slice(&(len as u64).to_be_bytes());
    }
    stream.write_all(&hdr)?;
    stream.write_all(payload)?;
    stream.flush()
}

/// WebSocket RFC 6455 closed-loop (`/api/ws/live?session=...`): assina
/// diretamente o `RingBuffer` in-memory via `LiveHub::wait_since` (acorda em
/// microssegundos sem polling de disco), com fallback incremental ao WAL.
fn stream_live_ws(db: &PathBuf, params: &HashMap<String, String>, head: &str, stream: &mut TcpStream) {
    let Some(key) = header_val(head, "sec-websocket-key") else {
        let _ = respond(stream, 400, "text/plain", b"Missing Sec-WebSocket-Key");
        return;
    };
    let accept = ws_accept_key(&key);
    let resp = format!(
        "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {accept}\r\n\r\n"
    );
    if stream.write_all(resp.as_bytes()).is_err() || stream.flush().is_err() {
        return;
    }
    let session = q(params, "session", "").to_string();
    let ring = neuralsgbd_storage::LiveHub::global().ring_for(&session);
    let mut next_ring_seq: u64 = 0;
    let mut wal_offset: u64 = 0;
    let mut last_sent_seq: i64 = -1;
    let mut last_ping = std::time::Instant::now();

    loop {
        // 1) Caminho quente in-memory: acorda imediatamente via Condvar (< 1 ms).
        let live_frames = ring.wait_since(next_ring_seq, std::time::Duration::from_millis(150));
        if !live_frames.is_empty() {
            for f in &live_frames {
                next_ring_seq = f.seq + 1;
                if f.seq as i64 > last_sent_seq {
                    last_sent_seq = f.seq as i64;
                    let summary = service::summarize_tail_frame(f);
                    let json = serde_json::to_string(&summary).unwrap_or_default();
                    if ws_send_frame(stream, 0x1, json.as_bytes()).is_err() {
                        return;
                    }
                }
            }
            continue;
        }
        // 2) Fallback incremental no WAL (quando outro processo grava no disco).
        if let Ok((frames, new_off)) = service::tail_frames_since(db, &session, wal_offset, 50) {
            wal_offset = new_off;
            for f in &frames {
                if f.seq as i64 > last_sent_seq {
                    last_sent_seq = f.seq as i64;
                    let json = serde_json::to_string(f).unwrap_or_default();
                    if ws_send_frame(stream, 0x1, json.as_bytes()).is_err() {
                        return;
                    }
                }
            }
        }
        if last_ping.elapsed() >= std::time::Duration::from_secs(10) {
            last_ping = std::time::Instant::now();
            if ws_send_frame(stream, 0x9, b"ping").is_err() {
                return;
            }
        }
    }
}

/// SSE contínuo: acorda via `LiveHub` (baixa latência) e faz fallback
/// incremental no WAL a partir do último offset válido.
fn stream_tail_sse(db: &PathBuf, params: &HashMap<String, String>, stream: &mut TcpStream) {
    let session = q(params, "session", "").to_string();
    let head = "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nCache-Control: no-cache\r\nConnection: keep-alive\r\nAccess-Control-Allow-Origin: *\r\n\r\n";
    if stream.write_all(head.as_bytes()).is_err() {
        return;
    }
    let ring = neuralsgbd_storage::LiveHub::global().ring_for(&session);
    let mut next_ring_seq: u64 = 0;
    let mut last_seq: i64 = -1;
    let mut offset: u64 = 0;
    let mut last_ping = std::time::Instant::now();
    loop {
        let live_frames = ring.wait_since(next_ring_seq, std::time::Duration::from_millis(150));
        if !live_frames.is_empty() {
            for f in &live_frames {
                next_ring_seq = f.seq + 1;
                if f.seq as i64 > last_seq {
                    last_seq = f.seq as i64;
                    let summary = service::summarize_tail_frame(f);
                    let line = format!("data: {}\n\n", serde_json::to_string(&summary).unwrap_or_default());
                    if stream.write_all(line.as_bytes()).is_err() || stream.flush().is_err() {
                        return;
                    }
                }
            }
            continue;
        }
        if let Ok((frames, new_offset)) = service::tail_frames_since(db, &session, offset, 50) {
            offset = new_offset;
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
        if last_ping.elapsed() >= std::time::Duration::from_secs(5) {
            last_ping = std::time::Instant::now();
            if stream.write_all(b": ping\n\n").is_err() {
                return;
            }
            let _ = stream.flush();
        }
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

const MAX_HTTP_BODY_BYTES: usize = 256 * 1024 * 1024;

fn find_header_end(buf: &[u8]) -> Option<usize> {
    buf.windows(4).position(|w| w == b"\r\n\r\n")
}

fn parse_content_length(head: &str) -> usize {
    header_val(head, "content-length")
        .and_then(|v| v.parse().ok())
        .unwrap_or(0)
}

fn header_val(head: &str, name: &str) -> Option<String> {
    head.lines().find_map(|l| {
        let (k, v) = l.split_once(':')?;
        k.trim().eq_ignore_ascii_case(name).then(|| v.trim().to_string())
    })
}

/// Lê cabeçalho e corpo HTTP em bytes crus (evita corrupção de UTF-8 multi-byte
/// ou payloads binários e respeita exatamente `Content-Length`).
fn read_http_request(stream: &mut TcpStream) -> Result<Option<(String, Vec<u8>)>> {
    stream.set_read_timeout(Some(std::time::Duration::from_secs(30))).ok();
    let mut raw = Vec::with_capacity(4096);
    let mut chunk = [0u8; 8192];
    let header_end = loop {
        if let Some(pos) = find_header_end(&raw) {
            break pos;
        }
        if raw.len() > 64 * 1024 {
            anyhow::bail!("cabeçalho HTTP excede 64 KiB");
        }
        let n = stream.read(&mut chunk)?;
        if n == 0 {
            return Ok(None);
        }
        raw.extend_from_slice(&chunk[..n]);
    };
    let head = String::from_utf8_lossy(&raw[..header_end]).into_owned();
    let content_length = parse_content_length(&head);
    if content_length > MAX_HTTP_BODY_BYTES {
        anyhow::bail!("corpo HTTP excede limite ({content_length} bytes)");
    }
    let body_start = header_end + 4;
    let mut body = Vec::with_capacity(content_length.min(1024 * 1024));
    body.extend_from_slice(&raw[body_start..]);
    while body.len() < content_length {
        let to_read = (content_length - body.len()).min(chunk.len());
        match stream.read(&mut chunk[..to_read]) {
            Ok(0) => break,
            Ok(k) => body.extend_from_slice(&chunk[..k]),
            Err(_) => break,
        }
    }
    if content_length > 0 && body.len() > content_length {
        body.truncate(content_length);
    }
    Ok(Some((head, body)))
}

fn handle(state: ServerState, mut stream: TcpStream) -> Result<()> {
    let db = state.db.clone();
    let peers = state.peers.clone();
    let node_id = state.node_id.clone();
    let Some((head, body_bytes)) = read_http_request(&mut stream)? else {
        return Ok(());
    };
    let body = String::from_utf8_lossy(&body_bytes);
    let mut first = head.lines().next().unwrap_or("").split_whitespace();
    let method = first.next().unwrap_or("GET");
    let target = first.next().unwrap_or("/");
    let (path, query) = target.split_once('?').unwrap_or((target, ""));
    let params = parse_query(query);

    if method == "OPTIONS" {
        return respond(&mut stream, 200, "text/plain", b"");
    }
    // WebSocket closed-loop direto no RingBuffer (< 1 ms de wakeup).
    if method == "GET" && path == "/api/ws/live" {
        stream_live_ws(&db, &params, &head, &mut stream);
        return Ok(());
    }
    // Streaming subscribe (SSE): LiveHub + fallback WAL incremental.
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
            ("POST", "/api/internal/replicate-segment-bin") => {
                let file_name = header_val(&head, "x-nsdb-file").unwrap_or_default();
                let session = header_val(&head, "x-nsdb-session").unwrap_or_default();
                let subject = header_val(&head, "x-nsdb-subject").unwrap_or_else(|| "cluster".into());
                let protocol = header_val(&head, "x-nsdb-protocol").unwrap_or_else(|| "CLUSTER_REPLICA".into());
                service::import_segment_bytes(&db, &file_name, &body_bytes, &session, &subject, &protocol)?;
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
                let max_points: usize = q(&params, "max_points", "1200").parse().unwrap_or(1200);
                let car = matches!(q(&params, "car", "0"), "1" | "true");
                if let Some(ch_list) = params.get("channels") {
                    let idxs: Vec<usize> = ch_list
                        .split(',')
                        .filter_map(|s| s.trim().parse().ok())
                        .collect();
                    Ok(serde_json::to_value(service::signal_view_multi(&db, session, seq, &idxs, max_points, car)?)?)
                } else if car {
                    let channel: usize = q(&params, "channel", "0").parse().unwrap_or(0);
                    Ok(serde_json::to_value(service::signal_view_multi(&db, session, seq, &[channel], max_points, true)?)?)
                } else {
                    let channel: usize = q(&params, "channel", "0").parse().unwrap_or(0);
                    Ok(serde_json::to_value(service::signal_view(&db, session, seq, Some(channel), None, max_points)?)?)
                }
            }
            ("GET", "/api/annotations") => {
                let session = q(&params, "session", "");
                let catalog = neuralsgbd_catalog::Catalog::open(&db)?;
                let annotations = catalog.list_annotations(session)?;
                let pulses = catalog.list_pulses(session)?;
                Ok(json!({"annotations": annotations, "pulses": pulses}))
            }
            ("GET", "/api/windows") => {
                let session = q(&params, "session", "");
                let dur: f64 = q(&params, "duration_s", "1").parse().unwrap_or(1.0);
                let step: f64 = q(&params, "step_s", "1").parse().unwrap_or(1.0);
                let clip: f64 = q(&params, "max_clipping", "0.01").parse().unwrap_or(0.01);
                let car = matches!(q(&params, "car", "0"), "1" | "true");
                let exclude: Vec<String> = q(&params, "exclude", "EOG")
                    .split(',')
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty())
                    .collect();
                if params.contains_key("peers") && !peers.is_empty() {
                    Ok(serde_json::to_value(cluster_query_windows(&db, &peers, session, dur, step, clip)?)?)
                } else {
                    let opts = service::QueryWindowsOpts {
                        duration_s: dur,
                        step_s: step,
                        max_clipping: clip,
                        car,
                        exclude_car: exclude,
                        ..Default::default()
                    };
                    Ok(serde_json::to_value(service::query_windows_with_opts(&db, session, &opts)?)?)
                }
            }
            ("POST", "/api/compact") => {
                Ok(serde_json::to_value(service::compact_wals(&db)?)?)
            }
            ("POST", "/api/sql") => {
                let b: Value = serde_json::from_str(&body).context("JSON inválido em /api/sql")?;
                let query = b["query"].as_str().unwrap_or("").trim();
                if query.is_empty() {
                    anyhow::bail!("campo 'query' vazio");
                }
                #[cfg(feature = "datafusion")]
                {
                    let rt = tokio::runtime::Runtime::new()?;
                    let out = rt.block_on(neuralsgbd_datafusion::run_sql(&db, query))?;
                    Ok(json!({"result": out, "engine": "datafusion"}))
                }
                #[cfg(not(feature = "datafusion"))]
                {
                    Ok(json!({
                        "result": "SQL completo via navegador requer build com --features datafusion.\nUse os controles acima ou recompile com: cargo build --release --features datafusion",
                        "engine": "lite"
                    }))
                }
            }
            ("POST", "/api/ingest-frame") => {
                let b: Value = serde_json::from_str(&body).context("JSON inválido em /api/ingest-frame")?;
                let session = b["session_id"].as_str().unwrap_or("live");
                let dev_ts = b["device_ts_ns"].as_i64().unwrap_or(0);
                let nch = b["n_channels"].as_u64().unwrap_or(1) as u16;
                let ns = b["n_samples"].as_u64().unwrap_or(1) as u16;
                let data: Vec<i16> = b["data"]
                    .as_array()
                    .map(|arr| arr.iter().map(|v| v.as_i64().unwrap_or(0) as i16).collect())
                    .unwrap_or_default();
                let summary = service::ingest_live_frame(&db, session, dev_ts, nch, ns, data)?;
                Ok(serde_json::to_value(summary)?)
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

/// Envia um payload binário cru (`application/octet-stream`) para um peer,
/// evitando overhead de Base64 (+33% de rede) e serialização JSON.
fn http_post_bytes(
    peer: &str,
    path: &str,
    headers: &[(&str, &str)],
    body: &[u8],
) -> Result<(u16, String)> {
    use std::io::Read as _;
    let hp = peer.trim_end_matches('/').strip_prefix("http://").unwrap_or(peer.trim_end_matches('/'));
    let mut stream = TcpStream::connect(hp).with_context(|| format!("conectar ao peer {peer}"))?;
    stream.set_read_timeout(Some(std::time::Duration::from_secs(30))).ok();
    let mut req = format!(
        "POST {path} HTTP/1.1\r\nHost: {hp}\r\nContent-Type: application/octet-stream\r\nContent-Length: {}\r\nConnection: close\r\n",
        body.len()
    );
    for &(k, v) in headers {
        req.push_str(&format!("{k}: {v}\r\n"));
    }
    req.push_str("\r\n");
    stream.write_all(req.as_bytes())?;
    stream.write_all(body)?;
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw)?;
    let text = String::from_utf8_lossy(&raw).into_owned();
    let status: u16 = text.split_whitespace().nth(1).and_then(|s| s.parse().ok()).unwrap_or(0);
    let body_text = text.splitn(2, "\r\n\r\n").nth(1).unwrap_or("").to_string();
    Ok((status, body_text))
}

/// Replica todos os segmentos da sessão para cada peer em binário cru (ADR-0007).
/// Retorna o nº de (segmento × peer) replicados.
pub fn replicate_segments(db: &PathBuf, session_id: &str, subject_id: &str, protocol: &str, peers: &[String]) -> Result<usize> {
    let catalog = neuralsgbd_catalog::Catalog::open(db)?;
    let segs = catalog.list_segments(Some(session_id))?;
    let mut count = 0usize;
    for seg in &segs {
        let bytes = std::fs::read(service::resolve_segment_path(db, &seg.path))?;
        let hdrs = [
            ("X-NSDB-File", seg.file_name.as_str()),
            ("X-NSDB-Session", session_id),
            ("X-NSDB-Subject", subject_id),
            ("X-NSDB-Protocol", protocol),
        ];
        for peer in peers {
            // peer fora do ar NÃO derruba a operação já concluída localmente:
            // registra e segue (resync posterior via `nsdb replicate`).
            match http_post_bytes(peer, "/api/internal/replicate-segment-bin", &hdrs, &bytes) {
                Ok((200, _)) => count += 1,
                Ok((status, _)) => eprintln!("cluster: peer {peer} respondeu {status}"),
                Err(e) => eprintln!("cluster: peer {peer} indisponível ({e:#}) — resync com `nsdb replicate`"),
            }
        }
    }
    Ok(count)
}

/// Placement distribuído por shard: para cada segmento, `targets[shard]`
/// decide o dono — `None` = fica neste nó; `Some(url)` = replica p/ o peer
/// e **move** (apaga a cópia local só após o peer confirmar 200).
/// Retorna (movidos, mantidos, falhas).
pub fn replicate_sharded(
    db: &PathBuf,
    session_id: &str,
    subject_id: &str,
    protocol: &str,
    targets: &[Option<String>],
) -> Result<(usize, usize, usize)> {
    let catalog = neuralsgbd_catalog::Catalog::open(db)?;
    let segs = catalog.list_segments(Some(session_id))?;
    let (mut moved, mut kept, mut failed) = (0usize, 0usize, 0usize);
    for seg in &segs {
        let shard = {
            let path = service::resolve_segment_path(db, &seg.path);
            match SegmentReader::open(&path) {
                Ok(r) => r.header.shard_index as usize,
                Err(_) => 0,
            }
        };
        let target: Option<&String> = targets.get(shard).and_then(|t| t.as_ref());
        let Some(peer) = target else {
            kept += 1;
            continue;
        };
        let bytes = std::fs::read(service::resolve_segment_path(db, &seg.path))?;
        let hdrs = [
            ("X-NSDB-File", seg.file_name.as_str()),
            ("X-NSDB-Session", session_id),
            ("X-NSDB-Subject", subject_id),
            ("X-NSDB-Protocol", protocol),
        ];
        match http_post_bytes(peer, "/api/internal/replicate-segment-bin", &hdrs, &bytes) {
            Ok((200, _)) => {
                let _ = std::fs::remove_file(service::resolve_segment_path(db, &seg.path));
                let _ = catalog.delete_segment(&seg.segment_id);
                moved += 1;
            }
            Ok((status, _)) => {
                eprintln!("placement: peer {peer} respondeu {status}");
                failed += 1;
            }
            Err(e) => {
                eprintln!("placement: peer {peer} indisponível ({e:#}); cópia local mantida");
                failed += 1;
            }
        }
    }
    Ok((moved, kept, failed))
}

/// Consulta fan-out paralela: local + cada peer em paralelo, mescladas e deduplicadas.
pub fn cluster_query_windows(
    db: &PathBuf,
    peers: &[String],
    session: &str,
    dur: f64,
    step: f64,
    clip: f64,
) -> Result<service::QueryWindowsResult> {
    let path = format!("/api/windows?session={session}&duration_s={dur}&step_s={step}&max_clipping={clip}");
    let (local, peer_results) = std::thread::scope(|scope| -> Result<(service::QueryWindowsResult, Vec<service::QueryWindowsResult>)> {
        let handles: Vec<_> = peers
            .iter()
            .map(|peer| {
                let path = path.as_str();
                scope.spawn(move || match http_request(peer, "GET", path, None) {
                    Ok((200, body)) => serde_json::from_str::<service::QueryWindowsResult>(&body).ok(),
                    Ok((st, _)) => {
                        eprintln!("cluster: peer {peer} respondeu {st}");
                        None
                    }
                    Err(e) => {
                        eprintln!("cluster: peer {peer} indisponível: {e:#}");
                        None
                    }
                })
            })
            .collect();
        let local = service::query_windows(db, session, dur, step, clip)?;
        let mut results = Vec::new();
        for h in handles {
            if let Ok(Some(r)) = h.join() {
                results.push(r);
            }
        }
        Ok((local, results))
    })?;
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

    #[test]
    fn http_header_e_content_length_bytes() {
        let payload = "ação-🧠-teste";
        let req = format!(
            "POST /api/assessments HTTP/1.1\r\nHost: localhost\r\nContent-Length: {}\r\n\r\n{}",
            payload.len(),
            payload
        );
        let raw = req.as_bytes();
        let end = find_header_end(raw).unwrap();
        let head = std::str::from_utf8(&raw[..end]).unwrap();
        assert_eq!(parse_content_length(head), payload.len());
        assert_eq!(&raw[end + 4..], payload.as_bytes());
    }

    #[test]
    fn websocket_rfc6455_accept_vector() {
        // Vetor oficial da RFC 6455 §1.3
        assert_eq!(
            ws_accept_key("dGhlIHNhbXBsZSBub25jZQ=="),
            "s3pPLMBiTxaQ9kYGzzhZRbK+xOo="
        );
    }
}
