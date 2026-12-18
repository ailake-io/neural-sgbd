# ADR-0006 — Interface visual web embutida no binário

**Contexto.** O SGBD precisa ser usável não só via CLI por pesquisadores/BCI:
visualizar sinal, qualidade (zone maps), sessões e escalas clínicas é parte do fluxo.

**Decisão.** Servidor HTTP mínimo em `std` (sem framework) no comando `nsdb serve`,
servindo SPA embutida (`src/web.rs`, HTML/CSS/JS inline, canvas 2D próprio)
+ API JSON (`/api/*`) sobre os mesmos serviços da CLI (`src/service.rs`).

**Motivo.** Zero dependência de CDN/framework, single-binary portável, abre em
qualquer navegador (`http://127.0.0.1:7878`). Framework web (axum/actix) e
build de frontend ficam para quando houver auth/multiusuário.

**Consequências.**
- A UI não é "mock": lê catálogo SQLite + segmentos `.nsg` reais.
- API JSON é a primeira versão do "protocolo de rede"; Arrow Flight SQL (Fase 4)
  convive com ela, não a substitui para a UI.
- Segurança MVP: bind em `127.0.0.1` apenas (uso local/embarcado).
