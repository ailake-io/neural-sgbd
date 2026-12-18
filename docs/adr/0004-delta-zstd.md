# ADR-0004 — Delta(i16) + Zstd; LPC como experimento

**Contexto.** Sinais de neurofisiologia são correlacionados amostra-a-amostra;
delta simples já captura a maior parte do ganho com custo O(n) e SIMD futuro trivial.
**Decisão.** MVP: Δ[i]=x[i]−x[i−1] em i16 (wrap-safe via i32 interno? não: delta de
i16 cabe em i32 — gravar delta como i32 LE só se necessário; MVP usa i16 wrapping com
reconstrução por soma wrapping, exato para qualquer sequência i16) → Zstd nível 3.
**Consequência.** Razão esperada 1.5–3×. LPC/Delta-of-Delta entram só com benchmark
em EEG real (Fase 2) provando ganho > custo de CPU.
