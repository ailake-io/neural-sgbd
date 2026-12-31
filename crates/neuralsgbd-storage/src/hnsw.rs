//! Índice vetorial HNSW sobre sketches espectrais de janelas
//! (embedding = bandpower[5] em log1p), p/ busca cross-window e cross-subject
//! com persistência em disco (`PersistedWindowIndex`).

use hnsw_rs::prelude::{DistCosine, Hnsw};
use serde::{Deserialize, Serialize};
use std::io;
use std::path::Path;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PersistedWindowEntry {
    pub session_id: String,
    pub subject_id: String,
    pub segment_file: String,
    pub segment_seq: u64,
    pub window_index: usize,
    pub start_sample: usize,
    pub embedding: [f32; 5],
}

/// Índice cross-subject persistido em disco (embeddings + metadados; recarrega
/// o grafo HNSW em memória em milissegundos sem descomprimir `.nsg`).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PersistedWindowIndex {
    /// Assinatura do catálogo (`n_sessions:n_segments:total_bytes`) p/ cache hit instantâneo.
    #[serde(default)]
    pub fingerprint: String,
    pub entries: Vec<PersistedWindowEntry>,
}

impl PersistedWindowIndex {
    pub fn save(&self, path: impl AsRef<Path>) -> io::Result<()> {
        let p = path.as_ref();
        if let Some(parent) = p.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let bytes = serde_json::to_vec(self)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;
        std::fs::write(p, bytes)
    }

    pub fn load(path: impl AsRef<Path>) -> io::Result<Self> {
        let bytes = std::fs::read(path.as_ref())?;
        serde_json::from_slice(&bytes)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))
    }

    pub fn search(&self, query: &[f32; 5], k: usize) -> Vec<(&PersistedWindowEntry, f32)> {
        if self.entries.is_empty() || k == 0 {
            return Vec::new();
        }
        let embs: Vec<[f32; 5]> = self.entries.iter().map(|e| e.embedding).collect();
        let idx = WindowIndex::build(&embs);
        idx.search(query, k)
            .into_iter()
            .filter_map(|(id, dist)| self.entries.get(id).map(|e| (e, dist)))
            .collect()
    }
}

/// Embedding de uma janela: log1p do bandpower por banda (delta..gamma).
pub fn bandpower_embedding(bandpower: &[f64; 5]) -> [f32; 5] {
    let mut out = [0f32; 5];
    for i in 0..5 {
        out[i] = (bandpower[i].max(0.0) + 1.0).ln() as f32;
    }
    out
}

pub struct WindowIndex {
    index: Hnsw<'static, f32, DistCosine>,
    len: usize,
}

impl WindowIndex {
    /// Constrói o índice sobre embeddings de dimensão 5 (ids = posição no slice).
    pub fn build(embeddings: &[[f32; 5]]) -> Self {
        let index = Hnsw::new(16, embeddings.len().max(1), 16, 200, DistCosine);
        for (id, emb) in embeddings.iter().enumerate() {
            index.insert((emb, id));
        }
        Self { index, len: embeddings.len() }
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// k vizinhos mais próximos (id, distância de cosseno), ordenados.
    pub fn search(&self, query: &[f32; 5], k: usize) -> Vec<(usize, f32)> {
        if self.len == 0 || k == 0 {
            return Vec::new();
        }
        self.index
            .search(query, k.min(self.len), 200)
            .iter()
            .map(|n| (n.d_id, n.distance))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn busca_vizinho_mais_proximo() {
        let embs = [
            bandpower_embedding(&[100.0, 1.0, 1.0, 1.0, 1.0]),   // delta dominante
            bandpower_embedding(&[90.0, 2.0, 1.0, 1.0, 1.0]),   // ≈ id 0
            bandpower_embedding(&[1.0, 1.0, 100.0, 1.0, 1.0]),  // alfa dominante
            bandpower_embedding(&[1.0, 1.0, 1.0, 1.0, 100.0]),  // gama dominante
        ];
        let idx = WindowIndex::build(&embs);
        let near0 = idx.search(&embs[0], 2);
        assert_eq!(near0[0].0, 0);
        assert_eq!(near0[1].0, 1, "segundo vizinho deve ser o delta-like id=1: {near0:?}");
        let near2 = idx.search(&embs[2], 1);
        assert_eq!(near2[0].0, 2);
    }
}
