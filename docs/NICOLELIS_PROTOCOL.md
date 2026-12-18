# Verificação: protocolo BMI do laboratório Nicolelis vs Neural-SGBD

> Pergunta: *o protocolo dos papers do Miguel Nicolelis pode ser atendido pelo nosso banco?*
> Fontes primárias consideradas: Carmena et al. (2003, *PLoS Biol* — "Learning to
> control a BMI for reaching and grasping by primates"); Nicolelis & Lebedev (2009,
> *Nat Rev Neurosci* — princípios de ensemble physiology); Turner, Patil & Nicolelis
> (cap. "Conceptual and Technical Approaches to Human Neural Ensemble Recordings");
> Li et al. (2009, *PLoS ONE* — UKF); O'Doherty et al. (2009, *Front Integr Neurosci* — ICMS).

## Requisitos extraídos dos papers

| # | Requisito do protocolo | Evidência no paper |
|---|---|---|
| R1 | Gravação simultânea de **conjuntos (ensembles) grandes** — centenas de neurônios, **múltiplas áreas** motoras (M1, PMd, SMA, S1, PP), single-unit **e** multiunit | Carmena 2003: 75–95 single-units + 95–175 multiunits simultâneos; contribuições por área medidas separadamente |
| R2 | **Estabilidade longitudinal da população** gravada (mesma sessão → semanas/meses) p/ estudar plasticidade | "vast majority of population remained stable for several weeks and, in some cases, months" |
| R3 | **Sessão estruturada em modos**: ~30 min de treino manual ("pole control") p/ ajustar decodificador → coeficientes fixos → "brain control"; múltiplas tarefas/dia | Carmena 2003 |
| R4 | **Decodificação contínua em tempo real**: taxas de disparo em bins de 100 ms (10 bins de história), modelos Wiener/Kalman/UKF prevendo posição, velocidade, força e **EMGs** simultaneamente | Carmena 2003; Li 2009 |
| R5 | **Latência do loop fechado de 60–90 ms** (modelo → robô), feedback visual (cursor) e atuador (robô 6DOF + gripper) | Carmena 2003 |
| R6 | **Multi-modal sincronizado**: neural + EMG de músculos do braço + cinemática (pole/joystick) + estado do robô, na mesma timeline | Carmena 2003; Li 2009 (joystick hold = participação ativa) |
| R7 | **Métricas comportamentais por tarefa/sessão** e análises de contribuição (neuron-dropping: desempenho vs subconjuntos de neurônios/áreas) | Carmena 2003 (Fig. 2) |
| R8 | **Longitudinal**: desempenho do animal e do BMI ao longo de dias de treino; reorganização funcional | Carmena 2003 |
| R9 | **Bidirecionalidade**: microestimulação intracortical (ICMS) como canal de feedback sensorial | O'Doherty 2009 |
| R10 | (Tradução clínica) Sistemas de 32–**1000 canais**, estabilidade de eletrodos, posição/identidade de cada contato | Turner et al., cap. 12 |

## Mapeamento requisito × banco

| # | Veredicto | Como / evidência | Lacuna |
|---|---|---|---|
| R1 | **Parcial** | Gravação multicanal contínua genérica: `Frame`/`SignalChunk` com N canais × taxa arbitrária; medido 1024 ch @ 20 kHz. Áreas: convenção de nome de canal (`M1-...`) + coords 3D em `electrodes` | **Single-unit sorting não existe**: o banco guarda sinal bruto i16; identidade de neurônios isolados, waveforms e qualidade de sorting não são modelados. Falta schema `units`/`spikes` (proposta abaixo) |
| R2 | **Parcial** | Mesmo `rig_id`+nomes de canal persistem entre sessões; catálogo longitudinal (`subjects`/`sessions`/`assessments`) | Sem tracking de identidade de neurônios entre dias (depende do item `units`) — hoje rastreável só por canal, não por neurônio |
| R3 | **Atende** | Sessões distintas por modo (`protocol='pole-control'` vs `'brain-control'`) ou eventos de modo via `annotate --kind mode_change`; catálogo liga tudo ao mesmo sujeito/sessão conforme o desenho | Coeficientes do decodificador treinado não têm registro próprio (ver R4) |
| R4 | **Atende (embutido) / Parcial (externo)** | Decodificador **no mesmo processo** lê o `RingBuffer` em memória (snapshot sem disco) — arquitetura embedded-first foi feita p/ isso; `tail` lê frames recentes do WAL. Dogmática externa: Flight SQL responde consultas, mas é snapshot, não *streaming subscribe* | Falta: API de subscrição contínua (p/ decodificadores Python/externos) e **model registry** (algoritmo + coeficientes + sessão de treino). Histórico de bins de 100ms = `SIGNAL_WINDOWS(duration=100ms)`/UDAF `bandpower` já existem |
| R5 | **Parcial** | Ring buffer em memória elimina disco do caminho quente; latência depende do lote da fonte (ex.: 256 amostras @30kHz = 8.5ms/frame; OpenBCI batch 25@250Hz = 100ms — configurável na fonte) | Sem garantia formal de 60–90ms ponta-a-ponta com decodificador+robô (é do sistema completo); WAL group-commit(16) no `record` fica **fora** do caminho do ring se o app empurrar p/ ring primeiro (pipeline customizado) |
| R6 | **Atende** | Sessões secundárias (EMG/cinemática) gravadas como sessões próprias e **alinhadas na timeline comum de ingestão** com drift corrigido: `ALIGN_NEAREST` (provado EEG 1000Hz + sEMG 250Hz); relógio duplo por segmento em todas as fontes | Sincronismo depende da qualidade do `device_ts` da fonte (se o equipamento não expõe relógio, resta o de ingestão) |
| R7 | **Atende** | Métricas por sessão em `assessments` (scale/score/data) e em anotações por trial (payload JSON); neuron-dropping = SQL sobre `signal` com subconjuntos de canais (ex.: `WHERE channel_name NOT LIKE 'PP-%'`), área via prefixo do canal | Análise de chance/Monte Carlo é do pipeline de análise (fora do banco, por desenho) |
| R8 | **Atende** | Longitudinal completo: `subjects`→`sessions` ao longo de meses, `assessments` datados, `SPLIT BY subject` p/ ML sem leakage de sujeito | — |
| R9 | **Atende (registro)** | Eventos de estimulação como anotações append-only versionadas com parâmetros completos: `annotate --kind stimulation --payload '{"channel":"S1-12","amplitude_uA":40,"freq_hz":100,"pulse_ms":200}'` | Controle de estimulação em tempo real = mesma ressalva de latência/streaming do R4/R5 |
| R10 | **Parcial** | Catálogo guarda rig, coordenadas 3D e referência por eletrodo; canais até 1024+ por sessão | **1000 ch @ 30 kHz contínuo = 60 MB/s crus > 28.5 MB/s medidos num nó** (incl. geração sintética no bench). Cluster atual faz shard **por sessão**, não intra-sessão. P/ esse regime: otimizações Fase 5 (WAL paralelo/SIMD) ou sharding intra-sessão |

## Exemplo trabalhado com o banco atual

```bash
B=./target/release/nsdb
# sessão de treino manual e sessão de controle cerebral (mesmo sujeito/rig)
$B --db nicolelis.nsdb ingest-synthetic --session pole-001 --subject monkey-c --channels 64 --rate 1000 --seconds 600 --seed 1
$B --db nicolelis.nsdb ingest-synthetic --session brain-001 --subject monkey-c --channels 64 --rate 1000 --seconds 600 --seed 2
$B --db nicolelis.nsdb annotate --session brain-001 --at-seconds 30 --kind mode_change \
     --payload '{"mode":"brain-control","decoder":"wiener","trained_on":"pole-001"}'
$B --db nicolelis.nsdb annotate --session brain-001 --at-seconds 45 --kind trial \
     --payload '{"task":"reach","target":"left","result":"hit","rt_ms":412}'
$B --db nicolelis.nsdb annotate --session brain-001 --at-seconds 45.2 --kind stimulation \
     --payload '{"channel":"S1-12","amplitude_uA":40,"freq_hz":100}'
$B --db nicolelis.nsdb tail --session brain-001 --frames 5        # leitura closed-loop recente
$B --db nicolelis.nsdb sql "SELECT count(*) FROM signal_windows  # neuron-dropping-like via SQL
   WHERE session_id='brain-001'"
```

## Extensões necessárias p/ atendimento integral (priorizadas)

1. **Schema de unidades/spike trains** — `units(unit_id, session_id, channel, area, waveform_json, sorting_quality)` e `spikes(unit_id, ts_ns)` como segmento de eventos; R1/R2/R7 no nível de neurônio.
2. **Subscribe streaming no ring buffer** (ex.: endpoint Flight `do_get` contínuo ou WebSocket na UI) p/ decodificadores fora do processo dentro de 60–90 ms; R4/R5/R9 externos.
3. **Model registry** — `decoders(decoder_id, algorithm, trained_on_session, params_json)`; R3/R4 reproduzíveis.
4. **Coluna `area` em `electrodes`** (hoje: prefixo do nome do canal) e sharding intra-sessão p/ ≥1000 ch @ 30 kHz contínuos; R1/R10.
5. **Importadores de spike legacy** (.plx/.nev) ao lado de EDF/BDF; R1.

## Atualização com trabalhos recentes (2018–2025)

Bibliografia completa verificada em `docs/NICOLELIS_RECENT_WORKS.md`. Impacto no mapa acima:

- **WANR (2018–2022, preprint ampliado 2025)**: o protocolo clínico não invasivo
  EEG-BMI+VR+robótica/FES com desfechos ASIA/LEMS/WISCI ao longo de meses é
  exatamente o modelo longitudinal do banco (`assessments` com essas escalas já
  estava no desenho original). Veredicto R8 **reforçado**.
- **BMBI/ICMS por movimento (2019 PNAS; perspectiva 2021)**: pulsos de estimulação
  disparados pela cinemática em tempo real. R9 passa de "registro de eventos" p/
  "log de pulsos timestampados sincronizados à cinemática" — vira extensão de
  schema priorizada, junto ao *subscribe streaming* (R4/R5).
- **DCS disparada por beta (2025)**: estimulação gatilhada por biomarcador —
  mesma conclusão: o caminho quente externo (streaming) é o próximo item de R&D.
- **Neuroprótese IR com tálamo (2025)**: gravações simultâneas S1 bilateral +
  VPM/POM reforçam a lacuna da coluna `area` (R1/R10), agora também subcortical.

## Veredicto

**O banco atende ao protocolo de aquisição, armazenamento durável, sincronização
multi-modal, eventos de tarefa/estimulação e análise longitudinal/offline do lab
Nicolelis — incluindo o caminho quente embutido p/ decodificação em tempo real.
Não atende ainda, como cidadão de primeira classe: spike sorting/unidades,
decodificadores externos via streaming, registry de modelos decodificadores e
operação sustentada de ~1000 canais @ 30 kHz num único nó.**
