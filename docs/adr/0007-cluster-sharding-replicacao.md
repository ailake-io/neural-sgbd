# ADR-0007 — Modo cluster: sharding por sessão, replicação de segmentos, fan-out

**Contexto.** Requisito: trabalhar distribuído em clusters, mantendo leveza
(single-binary) e performance. Raft/consenso completo é escopo de meses e não é
pré-condição para validar sharding+replicação+fan-out com dados reais.

**Decisão (Cluster MVP).**
1. **Nó** = processo `nsdb serve --node-id <id> --peers <url1,url2,...>` com seu
   próprio `--db` local (catálogo SQLite + WAL + segmentos no disco do nó).
2. **Sharding:** a sessão pertence ao nó que a ingeriu; a chave de shard é
   `hash(session_id)` (e, para treino, `SPLIT BY subject_id` garante sujeitos
   disjuntos entre nós). Sem migração automática de shard no MVP.
3. **Replicação (RF configurável, default 1=peer único quando há peers):**
   após o flush, o nó envia o `.nsg` ao(s) peer(s) via HTTP interno
   (`POST /api/internal/replicate-segment`, base64 — suficiente para segmentos
   de MB; streaming multipart é otimização futura). O peer grava o arquivo,
   cria subject/rig/session mínimos do header e registra no catálogo local.
   WAL **não** é replicado no MVP: ele é proteção local contra crash; o segmento
   replicado é a cópia durável entre nós. (Replicar WAL é evolução natural.)
4. **Fan-out de consulta:** `nsdb query-windows --peers ...` (e `/api/windows`
   com `?peers=`) busca `/api/segments` em cada nó, baixa via
   `/api/internal/segment-file` os `.nsg` da sessão que não estão locais
   (cache em `segments/cluster-cache/`), e executa o mesmo `query_windows`
   local sobre o conjunto. Paralelismo: threads por nó.
5. **Descoberta:** lista estática de peers (config). DNS/SD, gossip e Raft para o
   catálogo são Fase Cluster-2, atrás da mesma API (`/api/internal/*`).

**Consequências / limites honestos.**
- Sem eleição de líder: se um nó cair, suas sessões ficam indisponíveis até ele
  voltar (réplicas de segmento permitem leitura, não escrita failover).
- Catálogos são locais e divergentes por desenho; a visão global do cluster é
  agregação via fan-out, não um catálogo único transacional.
- Consistência: segmento replicado é imutável ⇒ replicação é idempotente
  (nome de arquivo determinístico); anotações/escalas replicam como linhas de
  catálogo quando o cliente escreve em qualquer nó (Fase Cluster-2: anti-entropy).
