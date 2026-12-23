//! Ring buffer bounded em memória para o hot path de closed-loop, com
//! notificação sub-milissegundo via `Condvar` (`wait_since`) e `LiveHub`
//! compartilhado para pub/sub in-memory (WebSocket, SSE, Flight e decodificadores
//! embutidos sem polling de disco).
//!
//! Semântica closed-loop: quando cheio, descarta o frame mais antigo
//! (perder o passado é aceitável; travar o produtor não é) e conta em `dropped`.

use neuralsgbd_core::Frame;
use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Condvar, Mutex, OnceLock, RwLock};
use std::time::{Duration, Instant};

pub struct RingBuffer {
    inner: Mutex<RingInner>,
    notify: Condvar,
    capacity_frames: usize,
}

struct RingInner {
    frames: VecDeque<Frame>,
    dropped: u64,
    pushed: u64,
}

impl RingBuffer {
    pub fn new(capacity_frames: usize) -> Self {
        assert!(capacity_frames > 0);
        Self {
            capacity_frames,
            inner: Mutex::new(RingInner { frames: VecDeque::new(), dropped: 0, pushed: 0 }),
            notify: Condvar::new(),
        }
    }

    /// Insere um frame e acorda imediatamente todos os assinantes em `wait_since`.
    /// Retorna `true` se um frame antigo foi descartado.
    pub fn push(&self, frame: Frame) -> bool {
        let dropped_one = {
            let mut inner = self.inner.lock().unwrap();
            inner.pushed += 1;
            let mut dropped_one = false;
            if inner.frames.len() >= self.capacity_frames {
                inner.frames.pop_front();
                inner.dropped += 1;
                dropped_one = true;
            }
            inner.frames.push_back(frame);
            dropped_one
        };
        self.notify.notify_all();
        dropped_one
    }

    pub fn len(&self) -> usize {
        self.inner.lock().unwrap().frames.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn dropped(&self) -> u64 {
        self.inner.lock().unwrap().dropped
    }

    pub fn pushed(&self) -> u64 {
        self.inner.lock().unwrap().pushed
    }

    pub fn latest_seq(&self) -> Option<u64> {
        self.inner.lock().unwrap().frames.back().map(|f| f.seq)
    }

    /// Snapshot ordenado por seq dos frames presentes (cópia; uso closed-loop
    /// de janelas curtas ou diagnóstico).
    pub fn snapshot(&self) -> Vec<Frame> {
        self.inner.lock().unwrap().frames.iter().cloned().collect()
    }

    /// Frames com `seq >= min_seq` (leitura incremental por um consumidor).
    pub fn since(&self, min_seq: u64) -> Vec<Frame> {
        self.inner
            .lock()
            .unwrap()
            .frames
            .iter()
            .filter(|f| f.seq >= min_seq)
            .cloned()
            .collect()
    }

    /// Aguarda até chegar ao menos um frame com `seq >= min_seq` ou vencer `timeout`.
    /// Acorda em microssegundos via `Condvar` (zero polling, zero disco).
    pub fn wait_since(&self, min_seq: u64, timeout: Duration) -> Vec<Frame> {
        let deadline = Instant::now() + timeout;
        let mut guard = self.inner.lock().unwrap();
        loop {
            let has_new = guard.frames.back().is_some_and(|f| f.seq >= min_seq);
            if has_new {
                return guard
                    .frames
                    .iter()
                    .filter(|f| f.seq >= min_seq)
                    .cloned()
                    .collect();
            }
            let now = Instant::now();
            if now >= deadline {
                return Vec::new();
            }
            let (g, res) = self.notify.wait_timeout(guard, deadline - now).unwrap();
            guard = g;
            if res.timed_out() {
                return guard
                    .frames
                    .iter()
                    .filter(|f| f.seq >= min_seq)
                    .cloned()
                    .collect();
            }
        }
    }
}

/// Hub pub/sub in-memory por sessão (compartilhado entre `SessionWriter`,
/// `record_from_source`, servidor WebSocket/SSE e Arrow Flight live subscribe).
pub struct LiveHub {
    rings: RwLock<HashMap<String, Arc<RingBuffer>>>,
    default_capacity: usize,
}

impl LiveHub {
    pub fn new(default_capacity: usize) -> Self {
        Self {
            rings: RwLock::new(HashMap::new()),
            default_capacity: default_capacity.max(16),
        }
    }

    /// Instância global do processo para conectar produtores e consumidores locais.
    pub fn global() -> &'static LiveHub {
        static HUB: OnceLock<LiveHub> = OnceLock::new();
        HUB.get_or_init(|| LiveHub::new(4096))
    }

    /// Retorna (ou cria) o `RingBuffer` da sessão.
    pub fn ring_for(&self, session_id: &str) -> Arc<RingBuffer> {
        if let Some(r) = self.rings.read().unwrap().get(session_id) {
            return r.clone();
        }
        let mut w = self.rings.write().unwrap();
        w.entry(session_id.to_string())
            .or_insert_with(|| Arc::new(RingBuffer::new(self.default_capacity)))
            .clone()
    }

    /// Publica um frame no `RingBuffer` da sessão e acorda todos os assinantes.
    pub fn publish(&self, session_id: &str, frame: Frame) -> bool {
        self.ring_for(session_id).push(frame)
    }

    pub fn active_sessions(&self) -> Vec<String> {
        self.rings.read().unwrap().keys().cloned().collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn frame(seq: u64) -> Frame {
        Frame::new(seq, 0, 0, 1, 2, vec![seq as i16, 0]).unwrap()
    }

    #[test]
    fn descarta_antigo_quando_cheio() {
        let rb = RingBuffer::new(3);
        for i in 0..5 {
            rb.push(frame(i));
        }
        assert_eq!(rb.dropped(), 2);
        let snap = rb.snapshot();
        assert_eq!(snap.iter().map(|f| f.seq).collect::<Vec<_>>(), vec![2, 3, 4]);
        assert_eq!(rb.since(3).len(), 2);
    }

    #[test]
    fn wait_since_acorda_em_baixa_latencia() {
        let hub = LiveHub::new(64);
        let ring = hub.ring_for("sess-live-test");
        let r2 = ring.clone();
        let t0 = Instant::now();
        let producer = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(10));
            r2.push(frame(42));
        });
        let got = ring.wait_since(42, Duration::from_secs(2));
        let elapsed = t0.elapsed();
        producer.join().unwrap();
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].seq, 42);
        assert!(elapsed < Duration::from_millis(200), "latência inesperada: {elapsed:?}");
    }
}
