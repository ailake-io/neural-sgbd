mod cluster;
mod service;
mod web;

use anyhow::{Context, Result};
use clap::{Parser, Subcommand, ValueEnum};
use neuralsgbd_catalog::Catalog;
use std::io::IsTerminal;
use std::path::PathBuf;

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum OutputFormat {
    Table,
    Json,
    Csv,
}

#[derive(Parser)]
#[command(name = "nsdb", version, about = "Neural-SGBD — SGBD nativo para neurodados/BCI (motor HTAP multi-modal)")]
struct Cli {
    /// Diretório do banco (catalog.sqlite + wal/ + segments/; também aceita env NSDB_DB)
    #[arg(long, env = "NSDB_DB", default_value = "neural-db")]
    db: PathBuf,
    /// Formato de saída global: table | json | csv
    #[arg(long, value_enum, default_value_t = OutputFormat::Table)]
    format: OutputFormat,
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Inicializa um banco vazio (catálogo + diretórios)
    Init,
    /// Shell interativo estilo duckdb (SQL do catálogo + SIGNAL_WINDOWS)
    Shell,
    /// Sobe a interface visual web (dashboard, sinal, qualidade, consultas, Neuralink & Segurança)
    Serve {
        #[arg(long, default_value = "127.0.0.1")] host: String,
        #[arg(long, default_value_t = 7878)] port: u16,
        #[arg(long, default_value = "node-1")] node_id: String,
        /// Peers do cluster, separados por vírgula: http://host:porta,...
        #[arg(long, default_value = "")] peers: String,
        /// Exige autenticação Bearer / X-API-Key (também ativa via env NSDB_REQUIRE_AUTH=1)
        #[arg(long, env = "NSDB_REQUIRE_AUTH")] require_auth: bool,
        /// Chave admin estática opcional (também aceita env NSDB_API_KEY)
        #[arg(long, env = "NSDB_API_KEY")] api_key: Option<String>,
        /// Certificado PEM para HTTPS/WSS nativo (requer build `--features tls`)
        #[arg(long)] tls_cert: Option<PathBuf>,
        /// Chave privada PEM para HTTPS/WSS nativo (requer build `--features tls`)
        #[arg(long)] tls_key: Option<PathBuf>,
        /// Habilita consenso Raft do catálogo + gossip + failover (também ativa se --peers for informado)
        #[arg(long)] raft: bool,
        /// URL anunciada deste nó para outros peers Raft (ex.: http://127.0.0.1:7878)
        #[arg(long)] advertise_url: Option<String>,
    },
    /// Ingere EEG sintético determinístico (WAL + segmentos + catálogo)
    IngestSynthetic {
        #[arg(long, default_value = "sess-demo-001")] session: String,
        #[arg(long, default_value = "S01")] subject: String,
        #[arg(long, default_value = "MI_FES_STROKE")] protocol: String,
        #[arg(long, default_value_t = 64)] channels: usize,
        #[arg(long, default_value_t = 1000)] rate: usize,
        #[arg(long, default_value_t = 10)] seconds: usize,
        #[arg(long, default_value_t = 4)] flush_seconds: usize,
        #[arg(long, default_value_t = 42)] seed: u64,
        /// Peers do cluster para replicar os segmentos (http://host:porta,...)
        #[arg(long, default_value = "")] peers: String,
        /// Shards intra-sessão (fatias contíguas de canais)
        #[arg(long, default_value_t = 1)] shards: usize,
        /// WAL via io_uring (build --features io-uring; fallback std)
        #[arg(long)] uring: bool,
        /// Codec lossless por bloco: delta-zstd | dod-zstd | lpc2-zstd | delta-lz4 | auto
        #[arg(long, default_value = "delta-zstd")] codec: String,
        /// Placement distribuído direto na ingestão: donos por shard separados por vírgula ('local' ou URL, ex.: local,http://127.0.0.1:7879)
        #[arg(long, default_value = "")] shard_targets: String,
        /// Nós Raft para commitar metadados da sessão distribuída com failover (http://n1,http://n2,...)
        #[arg(long, default_value = "")] raft_nodes: String,
    },
    /// Importa EDF/EDF+ (ex.: PhysioNet eegmmidb) para WAL+segmentos+catálogo
    ImportEdf {
        #[arg(long)] file: PathBuf,
        #[arg(long, default_value = "sess-edf-001")] session: String,
        #[arg(long, default_value = "S001")] subject: String,
        #[arg(long, default_value = "EEGMMI")] protocol: String,
        #[arg(long, default_value_t = 4)] flush_seconds: usize,
        #[arg(long, default_value = "")] peers: String,
    },
    /// Importa Zarr v2 [canais × amostras]
    ImportZarr {
        #[arg(long)] path: PathBuf,
        #[arg(long, default_value = "sess-zarr-001")] session: String,
        #[arg(long, default_value = "S01")] subject: String,
        #[arg(long, default_value = "ZARR")] protocol: String,
        #[arg(long, default_value_t = 1000.0)] rate: f64,
        #[arg(long, default_value_t = 4)] flush_seconds: usize,
    },
    /// Importação unificada com auto-detecção (.edf, .bdf, .csv, diretório Zarr v2)
    Import {
        path: PathBuf,
        #[arg(long, default_value = "sess-imp-001")] session: String,
        #[arg(long, default_value = "S001")] subject: String,
        #[arg(long, default_value = "IMPORT")] protocol: String,
        /// Taxa de amostragem (Hz), obrigatória para CSV/Zarr se diferente do padrão
        #[arg(long)] rate: Option<f64>,
        #[arg(long, default_value_t = 4)] flush_seconds: usize,
    },
    /// Exporta uma sessão (ou recorte) para .csv ou .npy (NumPy 2D float32 µV)
    Export {
        #[arg(long)] session: String,
        #[arg(long)] to: PathBuf,
        /// Canais separados por vírgula (vazio = todos)
        #[arg(long)] channels: Option<String>,
        #[arg(long)] start_s: Option<f64>,
        #[arg(long)] end_s: Option<f64>,
    },
    /// Remove WALs já persistidos e verificados em segmentos (recupera ~50% de disco)
    Compact,
    /// Lista segmentos (com join de sujeito) e tamanhos
    Segments {
        #[arg(long)] session: Option<String>,
    },
    /// SIGNAL_WINDOWS com pruning por zone map, CAR opcional e recorte canal/tempo
    QueryWindows {
        #[arg(long)] session: String,
        #[arg(long, default_value_t = 1.0)] duration_s: f64,
        #[arg(long, default_value_t = 1.0)] step_s: f64,
        #[arg(long, default_value_t = 0.01)] max_clipping: f64,
        /// Aplica re-referenciamento CAR (Common Average Reference) antes do DSP
        #[arg(long)] car: bool,
        /// Canais/prefixos excluídos da média CAR, separados por vírgula (ex.: EOG1,EOG2)
        #[arg(long, default_value = "EOG")] exclude: String,
        /// Subconjunto de canais separados por vírgula
        #[arg(long)] channels: Option<String>,
        /// Recorte temporal inicial (s desde início da sessão)
        #[arg(long)] start_s: Option<f64>,
        /// Recorte temporal final (s desde início da sessão)
        #[arg(long)] end_s: Option<f64>,
        /// Imprime resultado completo em JSON (atalho para --format json)
        #[arg(long)] json: bool,
        /// Peers do cluster para fan-out da consulta (http://host:porta,...)
        #[arg(long, default_value = "")] peers: String,
    },
    /// Verifica CRC de WALs e segmentos
    Verify,
    /// Trunca caudas corrompidas de WAL (após crash/kill -9)
    Recover,
    /// Backup consistente completo ou incremental para um diretório de banco
    Backup {
        #[arg(long)] to: PathBuf,
        /// Copia apenas arquivos novos/alterados (pula segmentos imutáveis já salvos)
        #[arg(long)] incremental: bool,
    },
    /// Backup das tabelas do catálogo (e opcionalmente signal_windows) em Apache Parquet ou Apache Iceberg v2
    BackupTables {
        /// Diretório de destino (arquivos .parquet ou warehouse Iceberg v2)
        #[arg(long)] to: PathBuf,
        /// Formato lakehouse: parquet | iceberg
        #[arg(long = "lake-format", default_value = "parquet")] lake_format: String,
        /// Subconjunto de tabelas separadas por vírgula (vazio = todas as 18 tabelas)
        #[arg(long)] tables: Option<String>,
        /// Inclui também a tabela analítica `signal_windows` (1s FFT/bandpower)
        #[arg(long)] include_windows: bool,
    },
    /// Restaura um banco a partir de um arquivo `.nsdb` ou diretório de backup
    Restore {
        #[arg(long)] from: PathBuf,
        #[arg(long)] to: PathBuf,
    },
    /// Empacota todo o banco em um único arquivo `.nsdb` portátil (CRC32 + Zstd)
    Pack {
        #[arg(long)] to: PathBuf,
    },
    /// Extrai um arquivo `.nsdb` para um diretório de banco e verifica CRC32
    Unpack {
        #[arg(long)] from: PathBuf,
        #[arg(long)] to: PathBuf,
    },
    /// Inspeciona conteúdo e integridade de um arquivo `.nsdb` sem extrair
    InspectArchive {
        #[arg(long)] file: PathBuf,
    },
    /// Política de retenção (remove segmentos/WALs de sessões expiradas mantendo auditoria)
    Retention {
        #[arg(long)] keep_sessions: Option<usize>,
        #[arg(long)] keep_days: Option<u64>,
        #[arg(long)] dry_run: bool,
    },
    /// Gerencia chaves de API RBAC (`read` | `ingest` | `admin`)
    Auth {
        #[command(subcommand)]
        action: AuthCmd,
    },
    /// Consulta trilha de auditoria clínica (`audit_log`, append-only)
    Audit {
        #[arg(long, default_value_t = 50)] limit: usize,
        #[arg(long)] action: Option<String>,
    },
    /// Grava de um equipamento/fonte: synthetic | csv:<path> | tcp:<addr> | lsl:<nome> | openbci-udp:<addr> | openbci-serial:<porta>
    Record {
        #[arg(long)] source: String,
        #[arg(long, default_value = "sess-rec-001")] session: String,
        #[arg(long, default_value = "S01")] subject: String,
        #[arg(long, default_value = "RECORD")] protocol: String,
        #[arg(long, default_value_t = 4)] flush_seconds: usize,
        #[arg(long, default_value_t = 0.0)] max_seconds: f64,
        // parâmetros da fonte sintética / CSV
        #[arg(long, default_value_t = 8)] channels: usize,
        #[arg(long, default_value_t = 250)] rate: usize,
        #[arg(long, default_value_t = 10)] seconds: usize,
        /// Replay CSV em tempo real (ritmo de dispositivo; p/ simulações)
        #[arg(long)] pace: bool,
        #[arg(long)] uring: bool,
    },
    /// Lista equipamentos/conectores suportados e como conectar
    Devices,
    /// ALIGN_NEAREST: alinha a sessão secundária à timeline/grade da primária
    Align {
        #[arg(long)] primary: String,
        #[arg(long)] secondary: String,
        #[arg(long)] target_rate: Option<f64>,
    },
    /// SPLIT BY subject_id determinístico (treino/teste por sujeito)
    Split {
        #[arg(long, default_value_t = 0.8)] ratio: f64,
        #[arg(long, default_value_t = 42)] seed: u64,
    },
    /// SQL completo via DataFusion (build --features datafusion):
    /// tabelas subjects/sessions/assessments/segments/signal/signal_windows
    Sql {
        query: String,
    },
    /// Servidor Arrow Flight SQL (build --features datafusion)
    Flight {
        #[arg(long, default_value = "127.0.0.1:7879")] addr: String,
    },
    /// Servidor pgwire (protocolo PostgreSQL, somente-leitura; build --features datafusion)
    #[command(name = "pgwire", alias = "pg-wire")]
    PgWire {
        #[arg(long, default_value = "127.0.0.1:5433")] addr: String,
    },
    /// Anota um evento de protocolo (cue/trial/estimulação/modo) — append-only versionado
    Annotate {
        #[arg(long)] session: String,
        /// Segundos desde o início da sessão (device clock)
        #[arg(long, default_value_t = 0.0)] at_seconds: f64,
        #[arg(long, default_value = "event")] kind: String,
        #[arg(long, default_value = "{}")] payload: String,
        #[arg(long)] supersedes: Option<String>,
    },
    /// Lista anotações de uma sessão
    Annotations {
        #[arg(long)] session: String,
        /// Visão temporal: vigentes até 'YYYY-MM-DD HH:MM:SS' (AS OF)
        #[arg(long)] as_of: Option<String>,
    },
    /// Últimos frames do WAL (leitura closed-loop recente, pré-flush)
    Tail {
        #[arg(long)] session: String,
        #[arg(long, default_value_t = 10)] frames: usize,
    },
    /// Registra unidade neural isolada (pós spike-sorting)
    UnitRegister {
        #[arg(long)] session: String,
        #[arg(long)] channel: String,
        #[arg(long, default_value = "")] area: String,
        #[arg(long)] quality: Option<f64>,
    },
    /// Lista unidades de uma sessão
    UnitList {
        #[arg(long)] session: String,
    },
    /// Adiciona spikes (offsets em segundos, separados por vírgula)
    SpikeAdd {
        #[arg(long)] unit: String,
        #[arg(long)] at_seconds: String,
    },
    /// Lista spikes de uma unidade
    SpikeList {
        #[arg(long)] unit: String,
        #[arg(long, default_value_t = 20)] limit: usize,
    },
    /// Registra pulso de estimulação (ICMS/FES/DCS)
    PulseAdd {
        #[arg(long)] session: String,
        #[arg(long)] at_seconds: f64,
        #[arg(long)] channel: String,
        #[arg(long)] amplitude_ua: Option<f64>,
        #[arg(long)] freq_hz: Option<f64>,
        #[arg(long)] width_ms: Option<f64>,
    },
    /// Lista pulsos de estimulação de uma sessão
    PulseList {
        #[arg(long)] session: String,
    },
    /// Replica segmentos de uma sessão para peers do cluster (resync)
    Replicate {
        #[arg(long)] session: String,
        #[arg(long, default_value = "")] peers: String,
    },
    /// Registra decodificador treinado (model registry)
    DecoderRegister {
        #[arg(long)] name: String,
        #[arg(long, default_value = "wiener")] algorithm: String,
        #[arg(long)] trained_on: String,
        #[arg(long, default_value = "{}")] params: String,
    },
    /// Lista decodificadores registrados
    DecoderList {
        #[arg(long)] trained_on: Option<String>,
    },
    /// Busca HNSW de janelas espectralmente similares à de referência
    Similar {
        #[arg(long)] session: String,
        #[arg(long, default_value_t = 0)] segment_seq: u64,
        #[arg(long, default_value_t = 0)] window_index: usize,
        #[arg(long, default_value_t = 5)] k: usize,
    },
    /// Busca HNSW persistida cross-subject (todas as sessões e sujeitos do banco)
    SimilarAll {
        #[arg(long)] session: String,
        #[arg(long, default_value_t = 0)] segment_seq: u64,
        #[arg(long, default_value_t = 0)] window_index: usize,
        #[arg(long, default_value_t = 5)] k: usize,
    },
    /// Registra saúde longitudinal de eletrodo/thread (Neuralink N1: impedância, SNR, retração)
    ElectrodeHealth {
        #[arg(long)] rig: String,
        #[arg(long)] channel: String,
        #[arg(long)] impedance_kohm: Option<f64>,
        #[arg(long)] snr_db: Option<f64>,
        #[arg(long, default_value = "active")] status: String,
    },
    /// Registra telemetria do implante (temperatura °C, bateria, perda de pacotes BLE)
    Telemetry {
        #[arg(long)] session: String,
        #[arg(long, default_value_t = 0.0)] at_seconds: f64,
        #[arg(long)] temp_c: Option<f64>,
        #[arg(long)] battery_pct: Option<f64>,
        #[arg(long)] ble_loss: Option<f64>,
        #[arg(long, default_value = "discharging")] charging: String,
    },
    /// Calibra um fosfeno no mapa retinotópico V1/V2 (Neuralink Blindsight, append-only versionado)
    PhospheneCalibrate {
        #[arg(long)] rig: String,
        #[arg(long)] channel: String,
        #[arg(long, allow_hyphen_values = true)] azimuth: f64,
        #[arg(long, allow_hyphen_values = true)] elevation: f64,
        #[arg(long, default_value_t = 1.0)] size: f64,
        #[arg(long)] threshold_ua: f64,
        #[arg(long)] saturation_ua: Option<f64>,
        #[arg(long, default_value = "white")] color: String,
        #[arg(long)] supersedes: Option<String>,
    },
    /// Consulta o mapa de fosfenos (com suporte temporal `--as-of`)
    PhospheneMap {
        #[arg(long)] rig: String,
        #[arg(long)] as_of: Option<String>,
    },
    /// Registra ensaio comportamental/psicofísico (N1 BPS/Fitts; Blindsight 2AFC/Landolt C)
    TrialAdd {
        #[arg(long)] session: String,
        #[arg(long, default_value_t = 0.0)] at_seconds: f64,
        #[arg(long)] task: String,
        #[arg(long, default_value = "{}")] stimulus: String,
        #[arg(long, default_value = "{}")] response: String,
        #[arg(long)] correct: Option<bool>,
        #[arg(long)] rt_ms: Option<f64>,
        #[arg(long)] bps: Option<f64>,
        #[arg(long)] map_version: Option<i64>,
        #[arg(long)] decoder: Option<String>,
    },
    /// Lista ensaios psicofísicos/motores de uma sessão
    TrialList {
        #[arg(long)] session: String,
    },
    /// Registra um stream multi-taxa dentro de uma sessão (LFP, spikes, câmera, eye-tracker)
    StreamAdd {
        #[arg(long)] session: String,
        #[arg(long)] name: String,
        #[arg(long)] modality: String,
        #[arg(long)] rate: f64,
        #[arg(long)] channels: usize,
        #[arg(long, default_value = "{}")] metadata: String,
    },
    /// Audita segurança eletroquímica de pulso bifásico (critério de Shannon k<=1.85 + balanço de carga)
    StimCheck {
        #[arg(long, allow_hyphen_values = true)] phase1_ua: f64,
        #[arg(long)] phase1_us: f64,
        #[arg(long, allow_hyphen_values = true)] phase2_ua: f64,
        #[arg(long)] phase2_us: f64,
        #[arg(long, default_value_t = 177.0)] area_um2: f64,
    },
    /// Placement por shard: move segmentos p/ o nó dono de cada shard ('local' ou URL por shard, separados por vírgula)
    ReplicateSharded {
        #[arg(long)] session: String,
        #[arg(long)] shard_peers: String,
    },
    /// Registra uma escala clínica longitudinal (WISCI, ASIA, Fugl-Meyer…)
    Assess {
        #[arg(long)] subject: String,
        #[arg(long)] scale: String,
        #[arg(long)] score: f64,
    },
    /// Benchmark de ingestão (sintético): vazão, compressão, WAL
    Bench {
        #[arg(long, default_value_t = 256)] channels: usize,
        #[arg(long, default_value_t = 20000)] rate: usize,
        #[arg(long, default_value_t = 2)] seconds: usize,
        /// Codec lossless: delta-zstd | dod-zstd | lpc2-zstd | delta-lz4 | auto
        #[arg(long, default_value = "delta-zstd")] codec: String,
    },
    /// Benchmark comparativo de codecs lossless (Delta+Zstd vs DoD+Zstd vs LPC2+Zstd vs Delta+LZ4)
    BenchCodecs {
        /// Sessão existente (opcional; se omitido usa sinal neural sintético)
        #[arg(long)] session: Option<String>,
        /// Arquivo EDF/BDF real opcional
        #[arg(long)] edf: Option<PathBuf>,
    },
    /// Exporta uma sessão para diretório BIDS v1.9 (EEG-BIDS ou iEEG-BIDS)
    ExportBids {
        #[arg(long)] session: String,
        #[arg(long)] to: PathBuf,
        /// Modalidade BIDS: eeg | ieeg
        #[arg(long, default_value = "eeg")] modality: String,
    },
    /// Importa um dataset BIDS (EEG-BIDS / iEEG-BIDS: EDF/BDF + *_events.tsv)
    ImportBids {
        #[arg(long)] path: PathBuf,
        #[arg(long, default_value_t = 4)] flush_seconds: usize,
    },
    /// Exporta uma sessão completa em estrutura NWB 2.7 (JSON estruturado)
    ExportNwb {
        #[arg(long)] session: String,
        #[arg(long)] to: PathBuf,
    },
    /// Zone map agregado por sessão (lido só dos footers NIDX, 0 blocos descomprimidos)
    ZoneMap {
        #[arg(long)] session: String,
    },
    /// EXPLAIN ANALYZE detalhado de SIGNAL_WINDOWS (blocos lidos/podados, bytes, codecs, latência)
    Explain {
        #[arg(long)] session: String,
        #[arg(long, default_value_t = 1.0)] duration_s: f64,
        #[arg(long, default_value_t = 1.0)] step_s: f64,
        #[arg(long, default_value_t = 0.01)] max_clipping: f64,
        #[arg(long)] car: bool,
    },
    /// Operações de Cluster HA (Raft status, proposta com failover automático, replicação de WAL)
    Cluster {
        #[command(subcommand)]
        action: ClusterCmd,
    },
}

#[derive(Subcommand)]
enum ClusterCmd {
    /// Consulta status Raft/gossip de um nó (`GET /api/cluster/status`)
    Status {
        #[arg(long, default_value = "http://127.0.0.1:7878")] node: String,
    },
    /// Propõe um CatalogCommand JSON com failover automático entre nós Raft
    Propose {
        /// Lista de nós candidatos separados por vírgula (http://n1,http://n2,http://n3)
        #[arg(long)] nodes: String,
        /// JSON do CatalogCommand (ex.: {"op":"upsert_subject","subject_id":"S09","label":"P9","protocol":"N1"})
        #[arg(long)] cmd_json: String,
        /// Chave de API opcional se RBAC estiver ativo
        #[arg(long, env = "NSDB_API_KEY")] api_key: Option<String>,
    },
    /// Replica fatia incremental do WAL local de uma sessão para peers standby (CRC32 + offset)
    ReplicateWal {
        #[arg(long)] session: String,
        #[arg(long)] peers: String,
        #[arg(long, default_value_t = 0)] from_offset: u64,
    },
}

#[derive(Subcommand)]
enum AuthCmd {
    /// Cria nova chave de API RBAC (o segredo é exibido uma única vez)
    CreateKey {
        #[arg(long)] name: String,
        /// Papel: read | ingest | admin
        #[arg(long, default_value = "read")] role: String,
    },
    /// Lista chaves cadastradas (sem segredos)
    ListKeys,
    /// Revoga uma chave pelo key_id
    RevokeKey {
        key_id: String,
    },
}

fn print_json<T: serde::Serialize>(v: &T) {
    println!("{}", serde_json::to_string_pretty(v).unwrap_or_default());
}

/// REPL estilo duckdb com histórico/edição (`rustyline` em TTY), SQL completo
/// via DataFusion quando compilado com `--features datafusion`, e meta-comandos.
fn run_shell(db: &PathBuf) -> Result<()> {
    #[cfg(feature = "datafusion")]
    let df_rt = Some(tokio::runtime::Runtime::new()?);
    #[cfg(not(feature = "datafusion"))]
    let df_rt: Option<()> = None;

    println!(
        "Neural-SGBD shell · banco: {} · {} · digite .help ou .exit",
        db.display(),
        if cfg!(feature = "datafusion") { "SQL DataFusion ativo" } else { "modo leve (catálogo + SIGNAL_WINDOWS)" }
    );
    let mut mode = OutputFormat::Table;
    let interactive = std::io::stdin().is_terminal();
    let mut rl = if interactive { rustyline::DefaultEditor::new().ok() } else { None };
    let stdin = std::io::stdin();

    loop {
        let line = if let Some(ref mut editor) = rl {
            match editor.readline("nsdb> ") {
                Ok(l) => {
                    let trimmed = l.trim();
                    if !trimmed.is_empty() {
                        let _ = editor.add_history_entry(trimmed);
                    }
                    l
                }
                Err(rustyline::error::ReadlineError::Interrupted) => continue,
                Err(_) => break,
            }
        } else {
            let mut l = String::new();
            if stdin.read_line(&mut l)? == 0 {
                break;
            }
            l
        };
        let q = line.trim();
        if q.is_empty() { continue; }
        if let Some(m) = q.strip_prefix(".mode ") {
            match m.trim().to_ascii_lowercase().as_str() {
                "table" => { mode = OutputFormat::Table; println!("mode = table"); }
                "json" => { mode = OutputFormat::Json; println!("mode = json"); }
                "csv" => { mode = OutputFormat::Csv; println!("mode = csv"); }
                other => eprintln!("modo desconhecido: {other} (use table|json|csv)"),
            }
            continue;
        }
        match q {
            ".exit" | ".quit" => break,
            ".help" => {
                println!("  .tables                 tabelas do catálogo e contagens");
                println!("  .schema                 esquema SQL das tabelas");
                println!("  .sessions               lista sessões gravadas");
                println!("  .status                 status resumido (JSON)");
                println!("  .compact                remove WALs já verificados em segmentos");
                println!("  .mode table|json|csv    formato de saída");
                println!("  SELECT ...              consulta SQL (DataFusion se habilitado, senão catálogo)");
                println!("  SIGNAL_WINDOWS('sess', duration=1, step=1)   janelas c/ pruning");
                println!("  .exit                   sair");
                continue;
            }
            ".tables" => {
                let st = service::status(db)?;
                println!("subjects={} sessions={} segments={} (wal {} arquivos, {:.2} MB; segs {:.2} MB)",
                    st.subjects, st.sessions, st.segments, st.wal_files,
                    st.wal_bytes as f64 / 1_048_576.0, st.segment_bytes as f64 / 1_048_576.0);
                continue;
            }
            ".schema" => {
                println!("subjects(subject_id, label, protocol)");
                println!("sessions(session_id, subject_id, rig_id, protocol, sample_rate_hz)");
                println!("assessments(subject_id, scale, score, assessed_at)");
                println!("segments(session_id, subject_id, file_name, seq, n_channels, n_samples, bytes_raw, bytes_compressed)");
                println!("units(unit_id, session_id, channel_name, area, sorting_quality)");
                println!("stimulation_pulses(session_id, channel_name, device_ts_ns, amplitude_uA, freq_hz)");
                println!("decoders(decoder_id, name, algorithm, trained_on_session, params_json)");
                println!("signal(session_id, segment_file, channel_name, sample_idx, device_ts_ns, ingest_ts_ns, value_uv)");
                println!("signal_windows(session_id, segment_file, window_index, start_sample, start_device_ts_ns, channels_used, mean_rms, max_clipping_ratio, bandpower_delta..gamma)");
                continue;
            }
            ".sessions" => {
                let sessions = Catalog::open(db)?.list_sessions()?;
                if mode == OutputFormat::Json {
                    print_json(&sessions);
                } else {
                    for s in sessions {
                        println!("{} · {} · {} · {}Hz · {}", s.session_id, s.subject_id, s.protocol, s.sample_rate_hz, s.started_at);
                    }
                }
                continue;
            }
            ".status" => { print_json(&service::status(db)?); continue; }
            ".compact" => { print_json(&service::compact_wals(db)?); continue; }
            _ => {}
        }
        #[cfg(feature = "datafusion")]
        {
            if let Some(ref rt) = df_rt {
                let upper = q.to_ascii_uppercase();
                if upper.starts_with("SELECT") || upper.starts_with("WITH") || upper.starts_with("EXPLAIN") || upper.starts_with("SHOW") {
                    match rt.block_on(neuralsgbd_datafusion::run_sql(db, q)) {
                        Ok(out) => { print!("{out}"); continue; }
                        Err(e) => { eprintln!("erro SQL: {e:#}"); continue; }
                    }
                }
            }
        }
        let _ = &df_rt;
        if let Err(e) = shell_query(db, q, mode) {
            eprintln!("erro: {e:#}");
        }
    }
    Ok(())
}

fn shell_query(db: &PathBuf, q: &str, mode: OutputFormat) -> Result<()> {
    let upper = q.to_ascii_uppercase();
    let catalog = Catalog::open(db)?;
    if upper.starts_with("SIGNAL_WINDOWS") {
        let session = q.split('\'').nth(1).unwrap_or("");
        let num_after = |kw: &str| -> f64 {
            upper.split(kw).nth(1)
                .and_then(|s| s.trim_start_matches(|c: char| !c.is_ascii_digit() && c != '.').split(|c: char| !c.is_ascii_digit() && c != '.').next())
                .and_then(|s| s.parse().ok()).unwrap_or(1.0)
        };
        let r = service::query_windows(db, session, num_after("DURATION"), num_after("STEP"), 0.01)?;
        if mode == OutputFormat::Json {
            print_json(&r);
        } else if mode == OutputFormat::Csv {
            println!("segment_seq,window_index,start_sample,channels_used,mean_rms,max_clipping_ratio,alpha");
            for w in &r.windows {
                println!("{},{},{},{},{:.4},{:.6},{:.4}", w.segment_seq, w.window_index, w.start_sample, w.channels_used, w.mean_rms, w.max_clipping_ratio, w.bandpower_mean[2]);
            }
        } else {
            println!("EXPLAIN: {} bloco(s) lido(s), {} podado(s)", r.explain.blocks_read, r.explain.blocks_pruned);
            for w in &r.windows {
                println!("seg#{} janela {} · amostra {} · {} canais · RMS {:.1}",
                    w.segment_seq, w.window_index, w.start_sample, w.channels_used, w.mean_rms);
            }
        }
        return Ok(());
    }
    if upper.starts_with("SELECT") {
        let table = upper.split("FROM").nth(1).unwrap_or("")
            .trim().split_whitespace().next().unwrap_or("").trim_end_matches(';').to_ascii_lowercase();
        let where_val = |col: &str| -> Option<String> {
            let pos = upper.find(&format!("{col}="))?;
            q[pos + col.len() + 1..].split('\'').nth(1).map(|s| s.to_string())
        };
        match table.as_str() {
            "segments" => {
                let segs = catalog.list_segments(where_val("SESSION_ID").as_deref())?;
                if mode == OutputFormat::Json { print_json(&segs); } else {
                    for s in segs {
                        println!("#{} {} · {} · {}ch · {} amostras · {}kB→{}kB",
                            s.seq, s.file_name, s.subject_id, s.n_channels, s.n_samples,
                            s.bytes_raw / 1024, s.bytes_compressed / 1024);
                    }
                }
            }
            "subjects" => {
                let subs = catalog.list_subjects()?;
                if mode == OutputFormat::Json { print_json(&subs); } else {
                    for s in subs { println!("{} · {} · {}", s.subject_id, s.label, s.protocol); }
                }
            }
            "sessions" => {
                let sess = catalog.list_sessions()?;
                if mode == OutputFormat::Json { print_json(&sess); } else {
                    for s in sess {
                        println!("{} · {} · {} · {}Hz", s.session_id, s.subject_id, s.protocol, s.sample_rate_hz);
                    }
                }
            }
            "assessments" => {
                let asms = catalog.list_assessments(where_val("SUBJECT_ID").as_deref())?;
                if mode == OutputFormat::Json { print_json(&asms); } else {
                    for a in asms { println!("{} · {} = {:?}", a.subject_id, a.scale, a.score); }
                }
            }
            _ => eprintln!("tabela não suportada no shell leve: {table} (build com --features datafusion para SQL completo)"),
        }
        return Ok(());
    }
    eprintln!("comando não suportado no shell — tente .help");
    Ok(())
}

fn main() -> Result<()> {
    // SIGPIPE padrão do Unix: `nsdb segments | head` deve terminar em silêncio, sem panic
    #[cfg(unix)]
    unsafe {
        libc::signal(libc::SIGPIPE, libc::SIG_DFL);
    }
    let cli = Cli::parse();
    let db = cli.db;
    let format = cli.format;
    match cli.cmd {
        Cmd::Init => {
            let _ = Catalog::open(&db).context("inicializar catálogo")?;
            std::fs::create_dir_all(service::wal_dir(&db))?;
            std::fs::create_dir_all(service::seg_dir(&db))?;
            println!("Banco inicializado em {}", db.display());
            println!("  UI visual:  nsdb --db {} serve", db.display());
        }
        Cmd::Serve { host, port, node_id, peers, require_auth, api_key, tls_cert, tls_key, raft, advertise_url } => {
            let peers: Vec<String> = peers.split(',').filter(|s| !s.trim().is_empty()).map(|s| s.trim().to_string()).collect();
            web::serve(web::ServeOpts {
                db,
                host,
                port,
                node_id,
                peers,
                require_auth,
                api_key,
                tls_cert,
                tls_key,
                raft_enabled: raft,
                advertise_url,
            })?;
        }
        Cmd::Shell => {
            run_shell(&db)?;
        }
        Cmd::IngestSynthetic { session, subject, protocol, channels, rate, seconds, flush_seconds, seed, peers, shards, uring, codec, shard_targets, raft_nodes } => {
            let block_codec = neuralsgbd_storage::BlockCodec::parse(&codec)
                .with_context(|| format!("codec inválido '{codec}' (use delta-zstd|dod-zstd|lpc2-zstd|delta-lz4|auto)"))?;
            let opts = service::IngestOpts {
                session_id: session, subject_id: subject, protocol,
                channels, sample_rate_hz: rate, seconds, flush_seconds,
                frame_samples: 256,
                seed, sync_wal: true, wal_sync_every_frames: 1, shard_count: shards, io_uring: uring,
                amplitude: 8000.0, codec: block_codec,
            };
            if !shard_targets.trim().is_empty() {
                let targets: Vec<Option<String>> = shard_targets
                    .split(',')
                    .map(|t| {
                        let t = t.trim();
                        if t.is_empty() || t == "local" { None } else { Some(t.to_string()) }
                    })
                    .collect();
                let rnodes: Vec<String> = raft_nodes
                    .split(',')
                    .filter(|s| !s.trim().is_empty())
                    .map(|s| s.trim().to_string())
                    .collect();
                let dist = web::ingest_distributed(&db, &opts, &targets, &rnodes)?;
                print_json(&dist);
            } else {
                let report = service::ingest_synthetic(&db, &opts)?;
                print_json(&report);
                let peer_list: Vec<String> = peers.split(',').filter(|s| !s.trim().is_empty()).map(|s| s.trim().to_string()).collect();
                if !peer_list.is_empty() {
                    let n = web::replicate_segments(&db, &report.session_id, &report.subject_id, &opts.protocol, &peer_list)?;
                    eprintln!("cluster: {n} cópia(s) de segmento replicadas para peers");
                }
                eprintln!("WAL durável + {} segmento(s) imutáveis. UI: nsdb --db {} serve",
                    report.segments.len(), db.display());
            }
        }
        Cmd::ImportEdf { file, session, subject, protocol, flush_seconds, peers } => {
            let report = service::import_edf(&db, &file, &session, &subject, &protocol, flush_seconds)?;
            print_json(&report);
            let peer_list: Vec<String> = peers.split(',').filter(|s| !s.trim().is_empty()).map(|s| s.trim().to_string()).collect();
            if !peer_list.is_empty() {
                let n = web::replicate_segments(&db, &report.session_id, &report.subject_id, &protocol, &peer_list)?;
                eprintln!("cluster: {n} cópia(s) de segmento replicadas para peers");
            }
        }
        Cmd::ImportZarr { path, session, subject, protocol, rate, flush_seconds } => {
            let report = service::import_zarr(&db, &path, &session, &subject, &protocol, rate, flush_seconds)?;
            print_json(&report);
        }
        Cmd::Import { path, session, subject, protocol, rate, flush_seconds } => {
            let report = service::import_auto(&db, &path, &session, &subject, &protocol, rate, flush_seconds)?;
            print_json(&report);
        }
        Cmd::Export { session, to, channels, start_s, end_s } => {
            let ch_list: Option<Vec<String>> = channels.map(|s| {
                s.split(',').map(|x| x.trim().to_string()).filter(|x| !x.is_empty()).collect()
            });
            let report = service::export_signal(&db, &session, &to, ch_list.as_deref(), start_s, end_s)?;
            if format == OutputFormat::Json {
                print_json(&report);
            } else {
                println!(
                    "exportado {} ({}) → {} ({}ch × {} amostras, {} bytes)",
                    report.session_id, report.format, report.path,
                    report.channels, report.samples_per_channel, report.bytes_written
                );
            }
        }
        Cmd::Compact => {
            let report = service::compact_wals(&db)?;
            if format == OutputFormat::Json {
                print_json(&report);
            } else {
                println!(
                    "compact: {} WAL(s) removido(s) ({:.2} MB recuperados), {} mantido(s)",
                    report.wals_removed,
                    report.bytes_reclaimed as f64 / 1_048_576.0,
                    report.wals_kept
                );
            }
        }
        Cmd::Segments { session } => {
            let segs = service::segments_with_quality(&db, session.as_deref())?;
            if format == OutputFormat::Json {
                print_json(&segs);
            } else if format == OutputFormat::Csv {
                println!("seq,file_name,session_id,subject_id,n_channels,n_samples,bytes_raw,bytes_compressed");
                for s in &segs {
                    println!("{},{},{},{},{},{},{},{}",
                        s.row.seq, s.row.file_name, s.row.session_id, s.row.subject_id,
                        s.row.n_channels, s.row.n_samples, s.row.bytes_raw, s.row.bytes_compressed);
                }
            } else {
                if segs.is_empty() {
                    println!("(nenhum segmento — rode ingest-synthetic)");
                }
                for s in &segs {
                    let ratio = if s.row.bytes_compressed > 0 { s.row.bytes_raw as f64 / s.row.bytes_compressed as f64 } else { 0.0 };
                    println!("#{} {} · {} · {}ch × {} amostras · {:.1}× compressão · {} KB→{} KB",
                        s.row.seq, s.row.file_name, s.row.subject_id, s.row.n_channels, s.row.n_samples,
                        ratio, s.row.bytes_raw / 1024, s.row.bytes_compressed / 1024);
                    let bad: Vec<&str> = s.blocks.iter()
                        .filter(|b| b.stats.flatline || b.stats.clipping_ratio > 0.01)
                        .map(|b| b.channel.as_str()).collect();
                    if !bad.is_empty() {
                        println!("   ⚠ canais com problema de qualidade: {}", bad.join(", "));
                    }
                }
                println!("total: {} segmento(s)", segs.len());
            }
        }
        Cmd::QueryWindows { session, duration_s, step_s, max_clipping, car, exclude, channels, start_s, end_s, json, peers } => {
            let peer_list: Vec<String> = peers.split(',').filter(|s| !s.trim().is_empty()).map(|s| s.trim().to_string()).collect();
            let opts = service::QueryWindowsOpts {
                duration_s,
                step_s,
                max_clipping,
                car,
                exclude_car: exclude.split(',').map(|s| s.trim().to_string()).filter(|s| !s.is_empty()).collect(),
                channels: channels.map(|s| s.split(',').map(|x| x.trim().to_string()).filter(|x| !x.is_empty()).collect()),
                start_s,
                end_s,
            };
            let r = if peer_list.is_empty() {
                service::query_windows_with_opts(&db, &session, &opts)?
            } else {
                web::cluster_query_windows(&db, &peer_list, &session, duration_s, step_s, max_clipping)?
            };
            if json || format == OutputFormat::Json {
                print_json(&r);
            } else if format == OutputFormat::Csv {
                println!("segment_seq,window_index,start_sample,channels_used,mean_rms,max_clipping_ratio,delta,theta,alpha,beta,gamma");
                for w in &r.windows {
                    println!("{},{},{},{},{:.4},{:.6},{:.4},{:.4},{:.4},{:.4},{:.4}",
                        w.segment_seq, w.window_index, w.start_sample, w.channels_used,
                        w.mean_rms, w.max_clipping_ratio,
                        w.bandpower_mean[0], w.bandpower_mean[1], w.bandpower_mean[2],
                        w.bandpower_mean[3], w.bandpower_mean[4]);
                }
            } else {
                println!("EXPLAIN: {} segmento(s) · {} blocos lidos · {} podados por zone map (clipping>{} ou flatline){}",
                    r.explain.segments, r.explain.blocks_read, r.explain.blocks_pruned, max_clipping,
                    if car { " · CAR ativo" } else { "" });
                for w in &r.windows {
                    println!("seg#{} janela {:>3} · amostra {:>7} · {} canais · RMS {:.1} · clipping {:.3}% · alfa(8–13Hz) {:.1}",
                        w.segment_seq, w.window_index, w.start_sample, w.channels_used,
                        w.mean_rms, w.max_clipping_ratio * 100.0, w.bandpower_mean[2]);
                }
                if r.windows.is_empty() {
                    println!("(nenhuma janela passou nos critérios)");
                }
            }
        }
        Cmd::Verify => {
            let results = service::verify_db(&db)?;
            let mut fails = 0;
            let mut keys: Vec<&String> = results.keys().collect();
            keys.sort();
            for k in keys {
                let v = &results[k];
                println!("{k}: {v}");
                if v.starts_with("FALHA") { fails += 1; }
            }
            if fails > 0 {
                anyhow::bail!("{fails} verificação(ões) falharam");
            }
        }
        Cmd::Backup { to, incremental } => {
            if incremental {
                let rep = service::backup_db_incremental(&db, &to)?;
                let bad = rep.verified.values().filter(|v| v.starts_with("FALHA")).count();
                if format == OutputFormat::Json {
                    print_json(&rep);
                } else {
                    println!(
                        "backup ({}) em {}: {} copiado(s), {} pulado(s), {:.2} MB, {} verificado(s) ({} falhas)",
                        rep.mode, to.display(), rep.files_copied, rep.files_skipped,
                        rep.bytes_copied as f64 / 1_048_576.0, rep.verified.len(), bad
                    );
                }
                if bad > 0 { anyhow::bail!("backup com verificações falhando"); }
            } else {
                let results = service::backup_db(&db, &to)?;
                let bad = results.values().filter(|v| v.starts_with("FALHA")).count();
                if format == OutputFormat::Json {
                    print_json(&results);
                } else {
                    println!("backup criado em {} ({} itens verificados, {} falhas)", to.display(), results.len(), bad);
                }
                if bad > 0 { anyhow::bail!("backup com verificações falhando"); }
            }
        }
        Cmd::BackupTables { to, lake_format, tables, include_windows } => {
            let fmt = service::LakehouseFormat::parse(&lake_format)?;
            let filter: Option<Vec<String>> = tables.map(|s| {
                s.split(',').map(|x| x.trim().to_string()).filter(|x| !x.is_empty()).collect()
            });
            let rep = service::backup_tables(&db, &to, fmt, filter.as_deref(), include_windows)?;
            if format == OutputFormat::Json {
                print_json(&rep);
            } else {
                println!(
                    "backup-tables ({}) → {}: {} tabela(s), {} linha(s), {:.2} KB",
                    rep.format, rep.dest, rep.tables_exported, rep.total_rows, rep.total_bytes as f64 / 1024.0
                );
                for t in &rep.tables {
                    if let Some(v) = t.iceberg_version {
                        println!("  {:22} {:>6} linhas · {:>8} B · iceberg v{}", t.table, t.rows, t.bytes, v);
                    } else {
                        println!("  {:22} {:>6} linhas · {:>8} B · {}", t.table, t.rows, t.bytes, t.data_file);
                    }
                }
            }
        }
        Cmd::Restore { from, to } => {
            let rep = service::restore_db(&from, &to)?;
            let bad = rep.verified.values().filter(|v| v.starts_with("FALHA")).count();
            if format == OutputFormat::Json {
                print_json(&rep);
            } else {
                println!(
                    "restore ({}) {} → {} ({} arquivos, {} verificados, {} falhas)",
                    rep.mode, rep.source, rep.dest, rep.files, rep.verified.len(), bad
                );
            }
            if bad > 0 { anyhow::bail!("restore com verificações falhando"); }
        }
        Cmd::Pack { to } => {
            let rep = service::pack_db(&db, &to)?;
            if format == OutputFormat::Json {
                print_json(&rep);
            } else {
                println!(
                    "empacotado {} ({} arquivos · {:.2} MB → {:.2} MB)",
                    rep.path, rep.files, rep.bytes_raw as f64 / 1_048_576.0, rep.bytes_archive as f64 / 1_048_576.0
                );
            }
        }
        Cmd::Unpack { from, to } => {
            let rep = service::unpack_db(&from, &to)?;
            let bad = rep.verified.values().filter(|v| v.starts_with("FALHA")).count();
            if format == OutputFormat::Json {
                print_json(&rep);
            } else {
                println!(
                    "extraído {} → {} ({} arquivos · {} verificados, {} falhas)",
                    rep.source, rep.dest, rep.files, rep.verified.len(), bad
                );
            }
            if bad > 0 { anyhow::bail!("unpack com verificações falhando"); }
        }
        Cmd::InspectArchive { file } => {
            let rep = service::inspect_nsdb(&file)?;
            if format == OutputFormat::Json {
                print_json(&rep);
            } else {
                println!(
                    "{}: {} arquivo(s) · bruto {:.2} MB · arquivo {:.2} MB",
                    rep.path, rep.files, rep.bytes_raw as f64 / 1_048_576.0, rep.bytes_archive as f64 / 1_048_576.0
                );
                for e in &rep.entries {
                    println!("  {:40} {:>10} B → {:>10} B [{}] crc={:#010x}", e.rel_path, e.raw_len, e.stored_len, e.codec, e.crc32);
                }
            }
        }
        Cmd::Retention { keep_sessions, keep_days, dry_run } => {
            let rep = service::apply_retention(&db, keep_sessions, keep_days, dry_run)?;
            if format == OutputFormat::Json {
                print_json(&rep);
            } else {
                println!(
                    "retention (dry_run={}): {} avaliadas, {} podadas, {} arquivos ({:.2} MB)",
                    rep.dry_run, rep.sessions_evaluated, rep.sessions_pruned.len(),
                    rep.files_removed, rep.bytes_reclaimed as f64 / 1_048_576.0
                );
            }
        }
        Cmd::Auth { action } => {
            let cat = Catalog::open(&db)?;
            match action {
                AuthCmd::CreateKey { name, role } => {
                    let r = neuralsgbd_catalog::Role::parse(&role)
                        .context("papel inválido: use read | ingest | admin")?;
                    let (row, secret) = cat.create_api_key(&name, r)?;
                    let _ = cat.append_audit("cli", "admin", "auth.create_key", &row.key_id, "ok", &serde_json::json!({"name": name, "role": r.as_str()}).to_string());
                    if format == OutputFormat::Json {
                        print_json(&serde_json::json!({"key": row, "secret": secret}));
                    } else {
                        println!("chave criada: {} ({}) papel={}", row.key_id, row.name, row.role);
                        println!("SEGREDO (salve agora — exibido uma única vez):\n  {secret}");
                    }
                }
                AuthCmd::ListKeys => {
                    let keys = cat.list_api_keys()?;
                    if format == OutputFormat::Json {
                        print_json(&keys);
                    } else {
                        for k in keys {
                            let st = k.revoked_at.as_deref().unwrap_or("ativa");
                            println!("{} · {:16} · {:6} · {} · {}", k.key_id, k.name, k.role, k.created_at, st);
                        }
                    }
                }
                AuthCmd::RevokeKey { key_id } => {
                    let ok = cat.revoke_api_key(&key_id)?;
                    let _ = cat.append_audit("cli", "admin", "auth.revoke_key", &key_id, if ok { "ok" } else { "not_found" }, "{}");
                    if format == OutputFormat::Json {
                        print_json(&serde_json::json!({"key_id": key_id, "revoked": ok}));
                    } else if ok {
                        println!("chave {key_id} revogada");
                    } else {
                        println!("chave {key_id} não encontrada ou já revogada");
                    }
                }
            }
        }
        Cmd::Audit { limit, action } => {
            let cat = Catalog::open(&db)?;
            let rows = cat.list_audit(limit, action.as_deref())?;
            if format == OutputFormat::Json {
                print_json(&rows);
            } else {
                for r in rows {
                    println!("{} | {:14} | {:6} | {:20} | {:24} | {}", r.ts, r.actor_id, r.role, r.action, r.resource, r.outcome);
                }
            }
        }
        Cmd::Recover => {
            let out = service::recover_db(&db)?;
            for (name, removed) in &out {
                if *removed > 0 {
                    println!("{name}: truncados {removed} byte(s) de cauda corrupta");
                } else {
                    println!("{name}: íntegro");
                }
            }
            if out.is_empty() { println!("(nenhum WAL encontrado)"); }
        }
        Cmd::Record { source, session, subject, protocol, flush_seconds, max_seconds, channels, rate, seconds, pace, uring } => {
            use neuralsgbd_connectors::NeuroSource;
            let mut src: Box<dyn NeuroSource> = if source == "synthetic" {
                Box::new(neuralsgbd_connectors::SyntheticSource::new(channels, rate as f64, seconds, 256))
            } else if let Some(path) = source.strip_prefix("csv:") {
                let csv = if pace {
                    neuralsgbd_connectors::CsvSource::open_paced(path, rate as f64, 64)
                } else {
                    neuralsgbd_connectors::CsvSource::open(path, rate as f64, 256)
                };
                Box::new(csv.with_context(|| format!("abrir CSV {path}"))?)
            } else if let Some(addr) = source.strip_prefix("tcp:") {
                eprintln!("aguardando produtor TCP em {addr} (1ª linha = nomes dos canais CSV)...");
                Box::new(neuralsgbd_connectors::TcpStreamSource::accept(addr, rate as f64, 32)
                    .with_context(|| format!("aceitar stream TCP em {addr}"))?)
            } else if let Some(stream_q) = source.strip_prefix("lsl:") {
                #[cfg(feature = "lsl")]
                {
                    Box::new(neuralsgbd_connectors::LslSource::connect(stream_q, 32, 10.0)
                        .with_context(|| format!("conectar ao stream LSL '{stream_q}'"))?)
                }
                #[cfg(not(feature = "lsl"))]
                {
                    let _ = stream_q;
                    anyhow::bail!("LSL nativo requer build com --features lsl (ou use --source tcp:127.0.0.1:16572 com ponte LSL)");
                }
            } else if let Some(addr) = source.strip_prefix("openbci-udp:") {
                Box::new(neuralsgbd_connectors::OpenBciUdpSource::bind(addr)
                    .with_context(|| format!("bind UDP {addr} (configure o WiFi Shield para este endereço)"))?)
            } else if let Some(dev) = source.strip_prefix("openbci-serial:") {
                #[cfg(feature = "serial")]
                {
                    Box::new(neuralsgbd_connectors::OpenBciSerialSource::open(dev)
                        .with_context(|| format!("abrir serial {dev}"))?)
                }
                #[cfg(not(feature = "serial"))]
                {
                    let _ = dev;
                    anyhow::bail!("fonte serial requer build com --features serial (requer libudev no Linux)");
                }
            } else {
                anyhow::bail!("--source desconhecido: {source}\nuse synthetic | csv:<path> | tcp:<addr> | lsl:<nome> | openbci-udp:<addr> | openbci-serial:<porta>");
            };
            let report = service::record_from_source(&db, &session, &subject, &protocol, src.as_mut(), flush_seconds, max_seconds, uring)?;
            print_json(&report);
        }
        Cmd::Devices => {
            println!("Equipamentos/conectores (docs/EQUIPAMENTOS.md):\n");
            for d in neuralsgbd_connectors::supported_devices() {
                println!("· {} [{}]\n  conexão: {}\n  {}", d.name, d.id, d.connection, d.detail);
            }
            println!("\nexemplos:");
            println!("  nsdb --db meu.nsdb record --source openbci-serial:/dev/ttyUSB0 --session s1");
            println!("  nsdb --db meu.nsdb record --source openbci-udp:0.0.0.0:12345 --session s1");
            println!("  nsdb --db meu.nsdb record --source csv:export.csv --rate 250 --session s1");
        }
        Cmd::Align { primary, secondary, target_rate } => {
            let r = service::align_sessions(&db, &primary, &secondary, target_rate)?;
            println!("ALIGN_NEAREST({secondary} → grade de {primary})");
            println!("  primário {}Hz · secundário {}Hz · alvo {}Hz", r.primary_rate_hz, r.secondary_rate_hz, r.target_rate_hz);
            println!("  overlap de ingestão: {}..{} ns", r.overlap_start_ingest_ns, r.overlap_end_ingest_ns);
            println!("  amostras alinhadas: {} · {} canais secundários · RMS médio alinhado {:.1}",
                r.output_samples, r.secondary_channels, r.secondary_aligned_mean_rms);
        }
        Cmd::Split { ratio, seed } => {
            let r = service::split_by_subject(&db, ratio, seed)?;
            println!("SPLIT BY subject RATIO ({ratio}, {}) SEED {seed}", 1.0 - ratio);
            println!("  treino: {} sujeitos {:?} · {} sessões", r.train_subjects.len(), r.train_subjects, r.train_sessions.len());
            println!("  teste : {} sujeitos {:?} · {} sessões", r.test_subjects.len(), r.test_subjects, r.test_sessions.len());
        }
        Cmd::Sql { query } => {
            #[cfg(feature = "datafusion")]
            {
                let rt = tokio::runtime::Runtime::new()?;
                let out = rt.block_on(neuralsgbd_datafusion::run_sql(&db, &query))?;
                print!("{out}");
            }
            #[cfg(not(feature = "datafusion"))]
            {
                let _ = &query;
                anyhow::bail!("SQL/DataFusion requer build com --features datafusion (binário padrão é leve, sem DataFusion)");
            }
        }
        Cmd::Flight { addr } => {
            #[cfg(feature = "datafusion")]
            {
                let rt = tokio::runtime::Runtime::new()?;
                rt.block_on(neuralsgbd_datafusion::serve_flight(&db, &addr))?;
            }
            #[cfg(not(feature = "datafusion"))]
            {
                let _ = &addr;
                anyhow::bail!("Flight SQL requer build com --features datafusion");
            }
        }
        Cmd::PgWire { addr } => {
            #[cfg(feature = "datafusion")]
            {
                let rt = tokio::runtime::Runtime::new()?;
                rt.block_on(neuralsgbd_datafusion::serve_pgwire(&db, &addr))?;
            }
            #[cfg(not(feature = "datafusion"))]
            {
                let _ = &addr;
                anyhow::bail!("pgwire requer build com --features datafusion");
            }
        }
        Cmd::Annotate { session, at_seconds, kind, payload, supersedes } => {
            let version = service::add_annotation(&db, &session, at_seconds, &kind, &payload, supersedes.as_deref())?;
            println!("anotação registrada: sessão={session} t={at_seconds}s kind={kind} versão={version}");
        }
        Cmd::Annotations { session, as_of } => {
            let catalog = Catalog::open(&db)?;
            let anns = match &as_of {
                Some(ts) => catalog.list_annotations_as_of(&session, ts)?,
                None => catalog.list_annotations(&session)?,
            };
            if anns.is_empty() { println!("(nenhuma anotação)"); }
            for a in anns {
                println!("v{} · t={}ns · {} · {} · supersedes={:?}",
                    a.version, a.device_ts_ns, a.kind, a.payload_json, a.supersedes_id);
            }
        }
        Cmd::Tail { session, frames } => {
            let tail = service::tail_frames(&db, &session, frames)?;
            for f in &tail {
                println!("seq {} · device {}ns · ingest {}ns · {}ch×{} · RMS {:.1}",
                    f.seq, f.device_ts_ns, f.ingest_ts_ns, f.n_channels, f.n_samples, f.mean_rms);
            }
            if tail.is_empty() { println!("(WAL vazio ou inexistente para {session})"); }
        }
        Cmd::UnitRegister { session, channel, area, quality } => {
            let u = service::register_unit(&db, &session, &channel, &area, quality)?;
            println!("unidade {} · canal {} · área '{}' · sessão {}", u.unit_id, u.channel_name, u.area, u.session_id);
        }
        Cmd::UnitList { session } => {
            let catalog = Catalog::open(&db)?;
            for u in catalog.list_units(&session)? {
                println!("{} · {} · área '{}' · qualidade {:?}", u.unit_id, u.channel_name, u.area, u.sorting_quality);
            }
        }
        Cmd::SpikeAdd { unit, at_seconds } => {
            let offsets: Vec<f64> = at_seconds.split(',').filter_map(|s| s.trim().parse().ok()).collect();
            let n = service::add_spikes_seconds(&db, &unit, &offsets)?;
            println!("{n} spike(s) registrados em {unit}");
        }
        Cmd::SpikeList { unit, limit } => {
            let catalog = Catalog::open(&db)?;
            for (d, g) in catalog.list_spikes(&unit, limit)? {
                println!("device {d}ns · ingest {g}ns");
            }
        }
        Cmd::PulseAdd { session, at_seconds, channel, amplitude_ua, freq_hz, width_ms } => {
            let p = service::add_pulse_at(&db, &session, at_seconds, &channel, amplitude_ua, freq_hz, width_ms)?;
            println!("pulso {} · t={}s · canal {} · {}µA @{}Hz", p.pulse_id, at_seconds, p.channel_name,
                p.amplitude_ua.map(|v| v.to_string()).unwrap_or_default(), p.freq_hz.map(|v| v.to_string()).unwrap_or_default());
        }
        Cmd::PulseList { session } => {
            let catalog = Catalog::open(&db)?;
            for p in catalog.list_pulses(&session)? {
                println!("{} · t={}ns · canal {} · {:?}µA · {:?}Hz · {:?}ms", p.pulse_id, p.device_ts_ns, p.channel_name, p.amplitude_ua, p.freq_hz, p.width_ms);
            }
        }
        Cmd::Replicate { session, peers } => {
            let peer_list: Vec<String> = peers.split(',').filter(|s| !s.trim().is_empty()).map(|s| s.trim().to_string()).collect();
            if peer_list.is_empty() { anyhow::bail!("--peers vazio"); }
            let catalog = Catalog::open(&db)?;
            let subject = catalog.list_segments(Some(&session))?.first().map(|s| s.subject_id.clone())
                .context("sessão sem segmentos para replicar")?;
            let protocol = catalog.list_sessions()?.iter().find(|s| s.session_id == session)
                .map(|s| s.protocol.clone()).unwrap_or_else(|| "CLUSTER_REPLICA".into());
            let n = web::replicate_segments(&db, &session, &subject, &protocol, &peer_list)?;
            println!("replicate: {n} cópia(s) de segmento entregues (sessão {session})");
        }
        Cmd::DecoderRegister { name, algorithm, trained_on, params } => {
            let d = service::register_decoder(&db, &name, &algorithm, &trained_on, &params)?;
            println!("decodificador {} · {} ({}) treinado em {}", d.decoder_id, d.name, d.algorithm, d.trained_on_session);
        }
        Cmd::DecoderList { trained_on } => {
            let catalog = Catalog::open(&db)?;
            for d in catalog.list_decoders(trained_on.as_deref())? {
                println!("{} · {} · {} · treinado em {} · {}", d.decoder_id, d.name, d.algorithm, d.trained_on_session, d.params_json);
            }
        }
        Cmd::Similar { session, segment_seq, window_index, k } => {
            let hits = service::similar_windows(&db, &session, segment_seq, window_index, k)?;
            if format == OutputFormat::Json {
                print_json(&hits);
            } else {
                if hits.is_empty() {
                    println!("(nenhuma janela similar além da referência)");
                }
                for h in hits {
                    println!("seg#{} janela {} · amostra {} · distância {:.4} · {}",
                        h.segment_seq, h.window_index, h.start_sample, h.distance, h.segment_file);
                }
            }
        }
        Cmd::SimilarAll { session, segment_seq, window_index, k } => {
            let hits = service::similar_cross_subject(&db, &session, segment_seq, window_index, k)?;
            if format == OutputFormat::Json {
                print_json(&hits);
            } else {
                if hits.is_empty() {
                    println!("(nenhuma janela similar cross-subject encontrada)");
                }
                for h in hits {
                    println!("{} [{}] seg#{} janela {} · distância {:.4}",
                        h.session_id, h.subject_id, h.segment_seq, h.window_index, h.distance);
                }
            }
        }
        Cmd::ElectrodeHealth { rig, channel, impedance_kohm, snr_db, status } => {
            let r = service::record_electrode_health(&db, &rig, &channel, impedance_kohm, snr_db, &status)?;
            if format == OutputFormat::Json { print_json(&r); } else {
                println!("saúde {} · {}/{} · status={} · Z={:?}kΩ · SNR={:?}dB",
                    r.health_id, r.rig_id, r.channel_name, r.status, r.impedance_kohm, r.snr_db);
            }
        }
        Cmd::Telemetry { session, at_seconds, temp_c, battery_pct, ble_loss, charging } => {
            let r = service::add_telemetry(&db, &session, at_seconds, temp_c, battery_pct, ble_loss, &charging)?;
            if format == OutputFormat::Json { print_json(&r); } else {
                println!("telemetria {} · t={}s · {:?}°C · bat={:?}% · loss={:?}",
                    r.telemetry_id, at_seconds, r.temp_c, r.battery_pct, r.ble_packet_loss);
            }
        }
        Cmd::PhospheneCalibrate { rig, channel, azimuth, elevation, size, threshold_ua, saturation_ua, color, supersedes } => {
            let r = service::calibrate_phosphene(
                &db, &rig, &channel, azimuth, elevation, size, threshold_ua, saturation_ua, &color, supersedes.as_deref(),
            )?;
            if format == OutputFormat::Json { print_json(&r); } else {
                println!("fosfeno {} v{} · {}/{} · ({:.1}°, {:.1}°) Ø{:.1}° · limiar {:.1}µA",
                    r.map_id, r.version, r.rig_id, r.channel_name, r.azimuth_deg, r.elevation_deg, r.size_deg, r.threshold_ua);
            }
        }
        Cmd::PhospheneMap { rig, as_of } => {
            let cat = Catalog::open(&db)?;
            let rows = match &as_of {
                Some(ts) => cat.list_phosphene_map_as_of(&rig, ts)?,
                None => cat.list_phosphene_map(Some(&rig))?,
            };
            if format == OutputFormat::Json { print_json(&rows); } else {
                for r in rows {
                    println!("v{} {} · ({:+.1}°, {:+.1}°) Ø{:.1}° · limiar {:.1}µA · {}",
                        r.version, r.channel_name, r.azimuth_deg, r.elevation_deg, r.size_deg, r.threshold_ua, r.color_hint);
                }
            }
        }
        Cmd::TrialAdd { session, at_seconds, task, stimulus, response, correct, rt_ms, bps, map_version, decoder } => {
            let r = service::add_psychophysics_trial(
                &db, &session, at_seconds, &task, &stimulus, &response, correct, rt_ms, bps, map_version, decoder.as_deref(),
            )?;
            if format == OutputFormat::Json { print_json(&r); } else {
                println!("trial {} · {} · correct={:?} · rt={:?}ms · bps={:?} · map_v={:?}",
                    r.trial_id, r.task_type, r.correct, r.reaction_time_ms, r.bps, r.phosphene_map_version);
            }
        }
        Cmd::TrialList { session } => {
            let rows = Catalog::open(&db)?.list_psychophysics_trials(Some(&session))?;
            if format == OutputFormat::Json { print_json(&rows); } else {
                for r in rows {
                    println!("{} · {} · correct={:?} · rt={:?}ms · bps={:?} · map_v={:?}",
                        r.trial_id, r.task_type, r.correct, r.reaction_time_ms, r.bps, r.phosphene_map_version);
                }
            }
        }
        Cmd::StreamAdd { session, name, modality, rate, channels, metadata } => {
            let r = service::add_session_stream(&db, &session, &name, &modality, rate, channels, &metadata)?;
            if format == OutputFormat::Json { print_json(&r); } else {
                println!("stream {} · {} ({}) · {}ch @ {}Hz", r.stream_id, r.name, r.modality, r.n_channels, r.sample_rate_hz);
            }
        }
        Cmd::StimCheck { phase1_ua, phase1_us, phase2_ua, phase2_us, area_um2 } => {
            let r = service::evaluate_stim_safety(phase1_ua, phase1_us, phase2_ua, phase2_us, area_um2);
            if format == OutputFormat::Json { print_json(&r); } else {
                println!(
                    "Shannon k={:.3} (limite ≤1.85) · Q1={:.3} nC · net={:.3} nC · D={:.1} µC/cm² · balanceado={} · SEGURO={}",
                    r.shannon_k, r.charge_phase1_nc, r.net_charge_nc, r.charge_density_uc_cm2, r.charge_balanced, r.safe_shannon
                );
            }
        }
        Cmd::ReplicateSharded { session, shard_peers } => {
            let targets: Vec<Option<String>> = shard_peers.split(',')
                .map(|t| { let t = t.trim(); if t.is_empty() || t == "local" { None } else { Some(t.to_string()) } })
                .collect();
            let catalog = Catalog::open(&db)?;
            let subject = catalog.list_segments(Some(&session))?.first().map(|s| s.subject_id.clone())
                .context("sessão sem segmentos")?;
            let protocol = catalog.list_sessions()?.iter().find(|s| s.session_id == session)
                .map(|s| s.protocol.clone()).unwrap_or_else(|| "CLUSTER_REPLICA".into());
            let (moved, kept, failed) = web::replicate_sharded(&db, &session, &subject, &protocol, &targets)?;
            println!("placement: {moved} segmento(s) movido(s), {kept} mantido(s) localmente, {failed} falha(s)");
            if failed > 0 {
                anyhow::bail!("placement com {failed} falha(s) (cópias locais preservadas)");
            }
        }
        Cmd::Assess { subject, scale, score } => {
            let catalog = Catalog::open(&db)?;
            catalog.upsert_subject(&subject, &subject, "")?;
            let id = format!("as-{}-{}", subject, std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH).map(|d| d.as_nanos()).unwrap_or(0));
            catalog.add_assessment(&neuralsgbd_catalog::Assessment {
                assessment_id: id, subject_id: subject.clone(), scale: scale.clone(),
                score: Some(score), assessed_at: String::new(), metadata_json: "{}".into(),
            })?;
            println!("{scale}={score} registrado para {subject} (join longitudinal com sessões habilitado)");
        }
        Cmd::Bench { channels, rate, seconds, codec } => {
            let block_codec = neuralsgbd_storage::BlockCodec::parse(&codec)
                .with_context(|| format!("codec inválido '{codec}'"))?;
            let opts = service::IngestOpts {
                session_id: format!("bench-{}ch-{}hz", channels, rate),
                subject_id: "BENCH".into(), protocol: "BENCH".into(),
                channels, sample_rate_hz: rate, seconds,
                frame_samples: 256, flush_seconds: 4, seed: 7,
                sync_wal: false, wal_sync_every_frames: 0, shard_count: 1, io_uring: false,
                amplitude: 8000.0, codec: block_codec,
            };
            let r = service::ingest_synthetic(&db, &opts)?;
            let ratio = if r.segments.is_empty() { 0.0 } else {
                r.segments.iter().map(|s| s.compression_ratio).sum::<f64>() / r.segments.len() as f64
            };
            println!("=== BENCH ingestão sintética (WAL sem fsync por frame; codec={}) ===", block_codec.as_str());
            println!("canais × Hz        : {} × {} = {} (canal·amostras/s)", channels, rate, channels * rate);
            println!("volume bruto       : {:.1} MB em {}s de sinal", r.raw_bytes as f64 / 1e6, seconds);
            println!("vazão WAL+segmento : {:.1} MB/s ({} ms wall)", r.throughput_mb_s, r.elapsed_ms);
            println!("compressão média   : {:.2}× ({})", ratio, block_codec.as_str());
            println!("WAL                : {:.1} MB · drift estimado {:.1} ppm", r.wal_bytes as f64 / 1e6, r.clock_drift_ppm);
        }
        Cmd::BenchCodecs { session, edf } => {
            let rows = service::bench_codecs_report(&db, session.as_deref(), edf.as_deref())?;
            if format == OutputFormat::Json {
                print_json(&rows);
            } else {
                println!("{:<12} {:>10} {:>10} {:>7} {:>10} {:>10}", "CODEC", "RAW (B)", "COMP (B)", "RATIO", "ENC MB/s", "DEC MB/s");
                for r in &rows {
                    println!(
                        "{:<12} {:>10} {:>10} {:>6.2}x {:>10.1} {:>10.1}",
                        r.codec, r.raw_bytes, r.compressed_bytes, r.ratio, r.encode_mb_s, r.decode_mb_s
                    );
                }
            }
        }
        Cmd::ExportBids { session, to, modality } => {
            let rep = service::export_bids(&db, &session, &to, &modality)?;
            if format == OutputFormat::Json {
                print_json(&rep);
            } else {
                println!(
                    "BIDS ({}) exportado → {} ({}ch × {} amostras, {} evento(s))",
                    rep.modality, rep.edf_path, rep.n_channels, rep.n_samples, rep.n_events
                );
            }
        }
        Cmd::ImportBids { path, flush_seconds } => {
            let rep = service::import_bids(&db, &path, flush_seconds)?;
            if format == OutputFormat::Json {
                print_json(&rep);
            } else {
                println!(
                    "BIDS importado de {}: {} run(s), {} evento(s) → sessões: {}",
                    rep.bids_dir, rep.runs_imported, rep.total_events, rep.sessions.join(", ")
                );
            }
        }
        Cmd::ExportNwb { session, to } => {
            let rep = service::export_nwb_json(&db, &session, &to)?;
            if format == OutputFormat::Json {
                print_json(&rep);
            } else {
                println!(
                    "NWB {} exportado → {} ({}ch × {} amostras, {} anotações, {} trials, {} bytes)",
                    rep.nwb_version, rep.path, rep.n_channels, rep.n_samples,
                    rep.n_annotations, rep.n_trials, rep.bytes_written
                );
            }
        }
        Cmd::ZoneMap { session } => {
            let zm = service::session_zone_map(&db, &session)?;
            if format == OutputFormat::Json {
                print_json(&zm);
            } else {
                println!(
                    "zone-map '{}': {} seg(s) · {:.2}s · codecs=[{}] · {:.2}× ({:.2}→{:.2} MB) · blocos={} (flatline={}) · RMS [{:.1}..{:.1}] · clip_max={:.2}%",
                    zm.session_id, zm.segments, zm.duration_s, zm.codecs.join(","),
                    zm.compression_ratio, zm.bytes_raw as f64 / 1e6, zm.bytes_compressed as f64 / 1e6,
                    zm.total_blocks, zm.flatline_blocks, zm.min_rms, zm.max_rms, zm.max_clipping_ratio * 100.0
                );
            }
        }
        Cmd::Explain { session, duration_s, step_s, max_clipping, car } => {
            let opts = service::QueryWindowsOpts {
                duration_s,
                step_s,
                max_clipping,
                car,
                ..Default::default()
            };
            let rep = service::explain_analyze_windows(&db, &session, &opts)?;
            if format == OutputFormat::Json {
                print_json(&rep);
            } else {
                println!("{}", rep.plan_text);
            }
        }
        Cmd::Cluster { action } => match action {
            ClusterCmd::Status { node } => {
                let (st, body) = web::http_request(&node, "GET", "/api/cluster/status", None)?;
                if st != 200 {
                    anyhow::bail!("nó {node} retornou HTTP {st}: {body}");
                }
                let val: serde_json::Value = serde_json::from_str(&body).context("JSON inválido")?;
                print_json(&val);
            }
            ClusterCmd::Propose { nodes, cmd_json, api_key } => {
                let node_list: Vec<String> = nodes
                    .split(',')
                    .filter(|s| !s.trim().is_empty())
                    .map(|s| s.trim().to_string())
                    .collect();
                let cmd: cluster::CatalogCommand = serde_json::from_str(&cmd_json)
                    .context("cmd_json inválido para CatalogCommand")?;
                let resp = cluster::propose_with_failover(&node_list, &cmd, api_key.as_deref())?;
                print_json(&resp);
            }
            ClusterCmd::ReplicateWal { session, peers, from_offset } => {
                let peer_list: Vec<String> = peers
                    .split(',')
                    .filter(|s| !s.trim().is_empty())
                    .map(|s| s.trim().to_string())
                    .collect();
                let (bytes, acks, new_off) = web::replicate_wal_incremental(&db, &session, &peer_list, from_offset)?;
                if format == OutputFormat::Json {
                    print_json(&serde_json::json!({
                        "session_id": session,
                        "bytes_sent": bytes,
                        "peers_acked": acks,
                        "peers_total": peer_list.len(),
                        "new_offset": new_off,
                    }));
                } else {
                    println!(
                        "WAL '{}' replicado: {} bytes (offset {} → {}) · acks {}/{}",
                        session, bytes, from_offset, new_off, acks, peer_list.len()
                    );
                }
            }
        },
    }
    Ok(())
}
