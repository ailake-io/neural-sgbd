//! Ring buffer bounded em memória para o hot path de closed-loop.
//!
//! MVP usa `Mutex<VecDeque>` (simples, correto). A troca por `rtrb`/SPSC
//! lock-free é localizada: produtores só chamam `push`, leitores só chamam
//! `snapshot`/`latest`. Roadmap Fase 5.
//!
//! Semântica closed-loop: quando cheio, descarta o frame mais antigo
//! (perder o passado é aceitável; travar o produtor não é) e conta em `dropped`.

use neuralsgbd_core::Frame;
use std::collections::VecDeque;
use std::sync::Mutex;

pub struct RingBuffer {
    inner: Mutex<RingInner>,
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
        }
    }

    /// Insere um frame. Retorna `true` se um frame antigo foi descartado.
    pub fn push(&self, frame: Frame) -> bool {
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
}
