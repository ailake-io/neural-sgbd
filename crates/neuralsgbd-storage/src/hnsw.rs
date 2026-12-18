//! Índice vetorial HNSW sobre sketches espectrais de janelas
//! (embedding = bandpower[5] em log1p), p/ busca cross-window/sessão
//! de padrões neurofisiológicos similares.

use hnsw_rs::prelude::{DistCosine, Hnsw};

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
