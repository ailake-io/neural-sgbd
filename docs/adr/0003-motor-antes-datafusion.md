# ADR-0003 — Motor de storage/DSP antes de DataFusion/Arrow Flight

**Contexto.** DataFusion tem build pesado e API instável entre versões; acoplar no dia 1
trava o projeto no compilador em vez de na durabilidade.
**Decisão.** Fases 1–3: traits próprias (`WalWriter`, `SegmentReader`, `dsp::*`) e CLI.
Fase 4: DataFusion vira adaptador fino sobre `SegmentReader`; Flight sobre o planner.
**Consequência.** A consulta NeuroSQL completa é meta da Fase 4, não pré-condição do MVP.
Se DataFusion mudar de API, só o adaptador quebra — formato em disco não.
