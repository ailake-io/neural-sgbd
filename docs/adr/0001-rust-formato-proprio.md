# ADR-0001 — Rust + formato próprio `.nsg`

**Contexto.** kHz contínuo, closed-loop, sem GC. Proposta original já recomenda Rust.
**Decisão.** Core em Rust; formato de segmento próprio channel-major com zone maps.
**Consequências.** Parse/serialização manual (endianness LE, CRC). Conversão EDF/Zarr
é importador (Fase 3), não formato de armazenamento — Parquet/Arrow são formato de
*troca* (Fase 4), não de persistência, pois zone maps de qualidade e leitura por canal
não são primitivas deles.
