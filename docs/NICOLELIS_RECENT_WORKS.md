# Miguel Nicolelis — papers e livros recentes (verificado)

Levantamento em 2026-12 a partir de Scholars@Duke, DOI/PubMed e editoras.
Separação rigorosa entre **publicado em periódico** e **preprint**.

## Papers recentes (2018–2025)

| Ano | Trabalho | Venue / DOI | Tipo | Relevância p/ o Neural-SGBD |
|---|---|---|---|---|
| 2025 | Khani, Nayar, Thomson & Nicolelis — *Use of a cortical neuroprosthesis to detect invisible light generates infrared light representations in two somatosensory thalamic nuclei* | Brain Network Disorders 1(1):28–48 · `10.1016/j.bnd.2024.11.001` | Artigo (autor sênior/correspondente) | Gravações simultâneas bilaterais S1 + VPM/POM talâmicos durante tarefa com ICMS; decoding por ML (SVC) e neuron-dropping (43 vs 55 neurônios). Reforça: multi-área cortical+subcortical (lacuna: coluna `area`) e análise por subconjunto de neurônios (SQL já resolve) |
| 2025 | Slack et al. (+ Nicolelis) — *Spinal cord stimulation restores locomotion in a Parkinson's disease patient and rodents* | Brain Stimulation · `10.1016/j.brs.2025.07.020` (PMID 40759323) | Artigo | **Estimulação disparada por biomarcador** (beta corticostriatal → DCS): loop fechado biomarcador→estimulação. Eleva a prioridade do *streaming subscribe* (R4/R5 do doc de conformidade) |
| 2025 | Zhao et al. (+ Nicolelis) — *Training with a non-invasive BMI + VR + robotic locomotion induces motor recovery and partial reversal of cortical atrophy in ASIA A paraplegics: randomized controlled trial* | medRxiv · `10.64898/2025.11.28.25340891` | **Preprint** (não revisado por pares) | Versão ampliada do protocolo WANR (abaixo): 19 pacientes ASIA A, desfechos LEMS/WISCI ao longo de 5–9 meses, neuroimagem longitudinal. Não citar como evidência definitiva |
| 2022 | Nicolelis et al. — *Training with noninvasive BMI, tactile feedback, and locomotion to enhance neurological recovery in individuals with complete paraplegia: randomized pilot study* | Scientific Reports · `10.1038/s41598-022-24864-5` (PMID 36446797) | Artigo (autor sênior) | **Protocolo clínico central**: EEG-BMI não invasivo + VR + locomoção assistida + feedback tátil; 2 blocos de 14 semanas + follow-up 8 semanas; desfechos motores/táteis/proprioceptivos. É exatamente o modelo `assessments`+sessões longitudinais do banco |
| 2021 | Nicolelis — *Brain–machine–brain interfaces as the foundation for the next generation of neuroprostheses* | National Science Review · `10.1093/nsr/nwab206` | Artigo de perspectiva/revisão (autor único) | BMBI: BMI + microestimulação S1 em tempo real (base nos trabalhos de 2011 com avatar/texturas). Desenho de referência p/ feedback bidirecional |
| 2019 | O'Doherty et al. (+ Nicolelis) — *Creating a neuroprosthesis for active tactile exploration of textures* | PNAS 116(43):21821–21827 · `10.1073/pnas.1908008116` | Artigo | Pulsos ICMS **disparados pelo movimento** (cada pulso = cruzamento de uma ranhura virtual); discriminação segue a lei de Weber. Requisito novo: log de pulsos de estimulação timestampados em ms junto à cinemática (hoje: `annotate` cobre, mas schema de pulsos é extensão natural) |
| 2019 | Selfslagh et al. (+ Nicolelis) — *Non-invasive, Brain-controlled FES for Locomotion Rehabilitation in Individuals with Paraplegia* | Scientific Reports · `10.1038/s41598-019-43041-9` | Artigo | BMI EEG (imagética L/R) disparando FES de 16 canais p/ gerar passos; 4.580 passos em 2 pacientes. Multi-modal: EEG + gatilhos FES + eventos de marcha (nosso `ALIGN_NEAREST` + annotations) |
| 2018 | Santos/ lab. Nicolelis — *Training with brain–machine interfaces, visuotactile feedback and assisted locomotion…* | PLoS ONE 13(11):e0206464 | Artigo | Origem clínica do WANR (Walk Again): recuperação neurológica parcial em paraplégicos crônicos com treino longo |

Contexto: Nicolelis é Professor Emérito na Duke e fundador do Instituto
Internacional de Neurociências de Natal (Edmond e Lily Safra) e do Nicolelis
Institute for Advanced Brain Studies. O chute inicial da Copa 2014 (Juliano
Pinto, exoesqueleto) é o marco público do programa.

## Livros

| Ano | Livro | Editora/notas |
|---|---|---|
| 2011 | *Beyond Boundaries: The New Neuroscience of Connecting Brains with Machines — and How It Will Change Our Lives* | Random House (EN). Best-seller que narra a ciência dos BMIs (macacos controlando robô à distância, exoesqueleto, "brainet") |
| 2011 (nova ed. 2025) | *Muito além do nosso eu* | Ed. Crítica/Planeta (PT); nova edição abril/2025, ISBN 978-85-422-3327-8, 496 p. Mesmo conteúdo-base de Beyond Boundaries, atualizado |
| 2016 (nova ed. 2025) | *Made in Macaíba* | Crítica (PT, 2016; nova ed. 2025) — memória da criação do instituto em Natal/Macaíba |
| 2020 | *O verdadeiro criador de tudo* | Crítica (PT, 2020). Teoria do cérebro como "computador orgânico" / cosmologia do autor (EN: *The True Creator of Everything*, 2022) |
| 2024 | *Nada mais será como antes* | Planeta (PT) — estreia na ficção científica |
| 2025 | *Ré Volução no país do Carnaval* | Planeta Minotauro (PT, out/2025) — segundo romance |

## O que muda na nossa análise de conformidade

Os trabalhos recentes **não contradizem** o mapa requisito→banco de
`docs/NICOLELIS_PROTOCOL.md`; reforçam três pontos:

1. **WANR é o protocolo clínico-alvo mais provável p/ este banco** (EEG não invasivo
   + VR + robótica/FES + meses de treino + escalas ASIA/LEMS/WISCI): o modelo
   `subjects→sessions→assessments + annotations + ALIGN_NEAREST` já atende.
2. **Estimulação disparada por biomarcador** (2025, beta→DCS) e **pulsos ICMS
   guiados por movimento** (2019) sobem a prioridade do *streaming subscribe*
   e de um log de pulsos de estimulação como schema de primeira classe.
3. **Multi-área incluindo tálamo** (2025) reforça a lacuna da coluna `area`
   em eletrodos/unidades (hoje só prefixo de nome de canal + coordenadas).
