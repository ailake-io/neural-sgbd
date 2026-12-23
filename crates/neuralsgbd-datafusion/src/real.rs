//! Adaptador Apache DataFusion para o Neural-SGBD (Fase 4, ADR-0003).
//!
//! Expõe o banco como tabelas SQL:
//! - catálogo: `subjects`, `sessions`, `assessments`, `segments` (MemTables
//!   materializadas do SQLite — JOINs longitudinais funcionam em SQL puro);
//! - `signal`: provedor que varre os segmentos `.nsg` (1 linha/amostra/canal),
//!   com pruning por zone map quando há filtro de clipping explícito via
//!   `signal_windows` (abaixo);
//! - `signal_windows`: janelas deslizantes pré-computadas pelo motor
//!   (`SIGNAL_WINDOWS` + zone maps + bandpower) — é o pushdown de DSP.
//!
//! Limites honestos do MVP DataFusion: o scan de `signal` materializa linhas
//! (amostras), portanto é voltado a consultas analíticas sobre janelas/canais,
//! não a varredura bruta de sinais de 20kHz. `RE_REFERENCE`/`BANDPOWER` como
//! UDFs vetorizadas sobre arrays entram na evolução (Fase 4b).

use anyhow::{Context, Result};
use async_trait::async_trait;
use datafusion::arrow::array::{
    Float64Array, Int32Array, Int64Array, RecordBatch, StringArray, UInt64Array,
};
use datafusion::arrow::datatypes::{DataType, Field, Schema};

use datafusion::catalog::Session;
use datafusion::datasource::{MemTable, TableProvider, TableType};
use datafusion::error::DataFusionError;
use datafusion::execution::context::SessionContext;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::{Expr, Operator, TableProviderFilterPushDown};
use datafusion::physical_expr::EquivalenceProperties;
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties};
use neuralsgbd_catalog::{Catalog, SegmentRow};
use std::any::Any;
use std::collections::HashSet;
use std::path::PathBuf;
use std::sync::Arc;

type DFResult<T> = std::result::Result<T, DataFusionError>;
type SchemaRef = Arc<Schema>;

fn field(name: &str, dt: DataType) -> Field {
    Field::new(name, dt, false)
}

// ---------------- filter pushdown + scan streaming por segmento ----------------

#[derive(Debug, Default, Clone)]
struct ScanPushdown {
    session_ids: Option<HashSet<String>>,
    channel_names: Option<HashSet<String>>,
    min_device_ts_ns: Option<i64>,
    max_device_ts_ns: Option<i64>,
    max_clipping_ratio: Option<f64>,
}

impl ScanPushdown {
    fn intersect_set(slot: &mut Option<HashSet<String>>, vals: HashSet<String>) {
        match slot {
            Some(cur) => cur.retain(|v| vals.contains(v)),
            None => *slot = Some(vals),
        }
    }

    fn from_filters(filters: &[Expr]) -> Self {
        let mut p = Self::default();
        for f in filters {
            p.apply_expr(f);
        }
        p
    }

    fn apply_expr(&mut self, expr: &Expr) {
        match expr {
            Expr::BinaryExpr(b) => match b.op {
                Operator::And => {
                    self.apply_expr(&b.left);
                    self.apply_expr(&b.right);
                }
                Operator::Eq | Operator::Gt | Operator::GtEq | Operator::Lt | Operator::LtEq => {
                    self.apply_cmp(&b.left, b.op, &b.right);
                }
                _ => {}
            },
            Expr::InList(in_list) if !in_list.negated => {
                if let Expr::Column(col) = in_list.expr.as_ref() {
                    let vals: HashSet<String> = in_list
                        .list
                        .iter()
                        .filter_map(|e| match e {
                            Expr::Literal(ScalarValue::Utf8(Some(s)))
                            | Expr::Literal(ScalarValue::LargeUtf8(Some(s))) => Some(s.clone()),
                            _ => None,
                        })
                        .collect();
                    if !vals.is_empty() {
                        match col.name.as_str() {
                            "session_id" => Self::intersect_set(&mut self.session_ids, vals),
                            "channel_name" => Self::intersect_set(&mut self.channel_names, vals),
                            _ => {}
                        }
                    }
                }
            }
            _ => {}
        }
    }

    fn apply_cmp(&mut self, left: &Expr, op: Operator, right: &Expr) {
        let (col_name, op, lit) = match (left, right) {
            (Expr::Column(c), Expr::Literal(s)) => (c.name.as_str(), op, s),
            (Expr::Literal(s), Expr::Column(c)) => {
                let flipped = match op {
                    Operator::Gt => Operator::Lt,
                    Operator::GtEq => Operator::LtEq,
                    Operator::Lt => Operator::Gt,
                    Operator::LtEq => Operator::GtEq,
                    other => other,
                };
                (c.name.as_str(), flipped, s)
            }
            _ => return,
        };
        match (col_name, op, lit) {
            ("session_id", Operator::Eq, ScalarValue::Utf8(Some(s)))
            | ("session_id", Operator::Eq, ScalarValue::LargeUtf8(Some(s))) => {
                Self::intersect_set(&mut self.session_ids, HashSet::from([s.clone()]));
            }
            ("channel_name", Operator::Eq, ScalarValue::Utf8(Some(s)))
            | ("channel_name", Operator::Eq, ScalarValue::LargeUtf8(Some(s))) => {
                Self::intersect_set(&mut self.channel_names, HashSet::from([s.clone()]));
            }
            ("device_ts_ns" | "start_device_ts_ns", Operator::GtEq | Operator::Gt, ScalarValue::Int64(Some(v))) => {
                self.min_device_ts_ns = Some(self.min_device_ts_ns.map_or(*v, |cur| cur.max(*v)));
            }
            ("device_ts_ns" | "start_device_ts_ns", Operator::LtEq | Operator::Lt, ScalarValue::Int64(Some(v))) => {
                self.max_device_ts_ns = Some(self.max_device_ts_ns.map_or(*v, |cur| cur.min(*v)));
            }
            ("max_clipping_ratio", Operator::LtEq | Operator::Lt, ScalarValue::Float64(Some(v))) => {
                self.max_clipping_ratio = Some(self.max_clipping_ratio.map_or(*v, |cur| cur.min(*v)));
            }
            _ => {}
        }
    }

    fn matches_segment(&self, seg: &SegmentRow) -> bool {
        if let Some(ref sids) = self.session_ids {
            if !sids.contains(&seg.session_id) {
                return false;
            }
        }
        if let Some(min_ts) = self.min_device_ts_ns {
            if seg.end_device_ts_ns < min_ts {
                return false;
            }
        }
        if let Some(max_ts) = self.max_device_ts_ns {
            if seg.start_device_ts_ns > max_ts {
                return false;
            }
        }
        true
    }
}

fn load_matching_segments(db: &PathBuf, pushdown: &ScanPushdown) -> DFResult<Vec<SegmentRow>> {
    let catalog = Catalog::open(db).map_err(|e| DataFusionError::External(Box::new(e)))?;
    let single_session = pushdown
        .session_ids
        .as_ref()
        .filter(|s| s.len() == 1)
        .and_then(|s| s.iter().next().map(|v| v.as_str()));
    let segments = catalog
        .list_segments(single_session)
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    Ok(segments.into_iter().filter(|s| pushdown.matches_segment(s)).collect())
}

fn resolve_seg_path(db: &PathBuf, stored: &str) -> PathBuf {
    if std::path::Path::new(stored).is_absolute() {
        PathBuf::from(stored)
    } else {
        db.join(stored)
    }
}

#[derive(Debug, Clone)]
enum StreamKind {
    Signal,
    Windows { duration_s: f64, step_s: f64, max_clipping: f64 },
}

/// ExecutionPlan streaming: lê 1 segmento `.nsg` por vez sob demanda,
/// aplicando pruning de sessão/canal/timestamp/zone-map, projection e limit.
#[derive(Debug)]
struct SegmentStreamExec {
    db: PathBuf,
    kind: StreamKind,
    segments: Vec<SegmentRow>,
    full_schema: SchemaRef,
    projection: Option<Vec<usize>>,
    pushdown: ScanPushdown,
    limit: Option<usize>,
    properties: PlanProperties,
}

impl SegmentStreamExec {
    fn new(
        db: PathBuf,
        kind: StreamKind,
        segments: Vec<SegmentRow>,
        full_schema: SchemaRef,
        projection: Option<&Vec<usize>>,
        pushdown: ScanPushdown,
        limit: Option<usize>,
    ) -> DFResult<Self> {
        let proj = projection.cloned();
        let projected_schema = match &proj {
            Some(indices) => Arc::new(full_schema.project(indices)?),
            None => full_schema.clone(),
        };
        let properties = PlanProperties::new(
            EquivalenceProperties::new(projected_schema),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Incremental,
            Boundedness::Bounded,
        );
        Ok(Self { db, kind, segments, full_schema, projection: proj, pushdown, limit, properties })
    }
}

impl DisplayAs for SegmentStreamExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "NsdbSegmentScan({:?}, segments={}, limit={:?})",
            self.kind,
            self.segments.len(),
            self.limit
        )
    }
}

impl ExecutionPlan for SegmentStreamExec {
    fn name(&self) -> &str {
        "NsdbSegmentScan"
    }
    fn as_any(&self) -> &dyn Any {
        self
    }
    fn properties(&self) -> &PlanProperties {
        &self.properties
    }
    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        Vec::new()
    }
    fn with_new_children(
        self: Arc<Self>,
        _children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }
    fn execute(
        &self,
        _partition: usize,
        _context: Arc<TaskContext>,
    ) -> DFResult<SendableRecordBatchStream> {
        let db = self.db.clone();
        let kind = self.kind.clone();
        let segments = self.segments.clone();
        let full_schema = self.full_schema.clone();
        let projection = self.projection.clone();
        let pushdown = self.pushdown.clone();
        let limit = self.limit;
        let out_schema = self.schema();

        let stream = futures::stream::unfold(
            (0usize, 0usize),
            move |(idx, emitted)| {
                let db = db.clone();
                let kind = kind.clone();
                let segments = segments.clone();
                let full_schema = full_schema.clone();
                let projection = projection.clone();
                let pushdown = pushdown.clone();
                async move {
                    let mut i = idx;
                    let mut count = emitted;
                    while i < segments.len() {
                        if let Some(lim) = limit {
                            if count >= lim {
                                return None;
                            }
                        }
                        let seg = &segments[i];
                        i += 1;
                        let batch_res = match &kind {
                            StreamKind::Signal => build_signal_segment_batch(
                                &db,
                                seg,
                                &full_schema,
                                &pushdown,
                                limit.map(|l| l.saturating_sub(count)),
                            ),
                            StreamKind::Windows { duration_s, step_s, max_clipping } => {
                                build_windows_segment_batch(
                                    &db,
                                    seg,
                                    &full_schema,
                                    *duration_s,
                                    *step_s,
                                    *max_clipping,
                                    &pushdown,
                                )
                            }
                        };
                        match batch_res {
                            Err(e) => return Some((Err(e), (segments.len(), count))),
                            Ok(None) => continue,
                            Ok(Some(mut batch)) => {
                                if batch.num_rows() == 0 {
                                    continue;
                                }
                                if let Some(lim) = limit {
                                    let rem = lim.saturating_sub(count);
                                    if batch.num_rows() > rem {
                                        batch = batch.slice(0, rem);
                                    }
                                }
                                count += batch.num_rows();
                                let projected = match &projection {
                                    Some(p) => batch.project(p).map_err(DataFusionError::from),
                                    None => Ok(batch),
                                };
                                return Some((projected, (i, count)));
                            }
                        }
                    }
                    None
                }
            },
        );
        Ok(Box::pin(RecordBatchStreamAdapter::new(out_schema, stream)))
    }
}

fn build_signal_segment_batch(
    db: &PathBuf,
    seg: &SegmentRow,
    schema: &SchemaRef,
    pushdown: &ScanPushdown,
    row_cap: Option<usize>,
) -> DFResult<Option<RecordBatch>> {
    let path = resolve_seg_path(db, &seg.path);
    let reader = neuralsgbd_storage::SegmentReader::open(&path)
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    let dt = 1e9 / reader.header.sample_rate_hz;
    let (mut sessions, mut files, mut channels, mut idxs, mut devs, mut ings, mut vals) =
        (Vec::new(), Vec::new(), Vec::new(), Vec::new(), Vec::new(), Vec::new(), Vec::new());

    // Pushdown por canal: descomprime SOMENTE os canais pedidos no WHERE.
    for block in &reader.blocks {
        let name = &reader.header.channel_names[block.channel_idx];
        if let Some(ref wanted) = pushdown.channel_names {
            if !wanted.contains(name) {
                continue;
            }
        }
        let samples = reader
            .read_channel(block.channel_idx)
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        for (i, &v) in samples.iter().enumerate() {
            let dev_ts = reader.header.start_device_ts_ns + (i as f64 * dt) as i64;
            if let Some(min_ts) = pushdown.min_device_ts_ns {
                if dev_ts < min_ts {
                    continue;
                }
            }
            if let Some(max_ts) = pushdown.max_device_ts_ns {
                if dev_ts > max_ts {
                    break;
                }
            }
            sessions.push(seg.session_id.clone());
            files.push(seg.file_name.clone());
            channels.push(name.clone());
            idxs.push(i as u64);
            devs.push(dev_ts);
            ings.push(reader.header.clock.device_to_ingest(dev_ts));
            vals.push(v as i32);
            if let Some(cap) = row_cap {
                if vals.len() >= cap {
                    break;
                }
            }
        }
        if let Some(cap) = row_cap {
            if vals.len() >= cap {
                break;
            }
        }
    }
    if vals.is_empty() {
        return Ok(None);
    }
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(StringArray::from(sessions)),
            Arc::new(StringArray::from(files)),
            Arc::new(StringArray::from(channels)),
            Arc::new(UInt64Array::from(idxs)),
            Arc::new(Int64Array::from(devs)),
            Arc::new(Int64Array::from(ings)),
            Arc::new(Int32Array::from(vals)),
        ],
    )?;
    Ok(Some(batch))
}

fn build_windows_segment_batch(
    db: &PathBuf,
    seg: &SegmentRow,
    schema: &SchemaRef,
    duration_s: f64,
    step_s: f64,
    default_max_clip: f64,
    pushdown: &ScanPushdown,
) -> DFResult<Option<RecordBatch>> {
    let path = resolve_seg_path(db, &seg.path);
    let reader = neuralsgbd_storage::SegmentReader::open(&path)
        .map_err(|e| DataFusionError::External(Box::new(e)))?;
    let rate = reader.header.sample_rate_hz;
    let max_clip = pushdown
        .max_clipping_ratio
        .map_or(default_max_clip, |c| default_max_clip.min(c));
    let dur = (duration_s * rate) as usize;
    let step = ((step_s * rate) as usize).max(1);

    let (mut sess, mut files, mut wi, mut starts, mut tss, mut chs, mut rmss, mut clips, mut bps) = (
        Vec::new(), Vec::new(), Vec::new(), Vec::new(), Vec::new(),
        Vec::new(), Vec::new(), Vec::new(), Vec::<[f64; 5]>::new(),
    );

    // Fast path: janela única cobrindo o segmento inteiro → zone maps sem descomprimir.
    if dur > 0 && dur == reader.header.n_samples_per_channel && step >= dur {
        let mut kept = 0usize;
        let mut rms_sum = 0.0;
        let mut bp = [0.0; 5];
        let mut clip_max = 0.0f64;
        for block in &reader.blocks {
            let s = &block.stats;
            if s.clipping_ratio <= max_clip && !s.flatline {
                kept += 1;
                rms_sum += s.rms;
                clip_max = clip_max.max(s.clipping_ratio);
                for b in 0..5 {
                    bp[b] += s.bandpower[b];
                }
            }
        }
        if kept > 0 {
            let nch = kept as f64;
            sess.push(seg.session_id.clone());
            files.push(seg.file_name.clone());
            wi.push(0u64);
            starts.push(0u64);
            tss.push(reader.header.start_device_ts_ns);
            chs.push(kept as u64);
            rmss.push(rms_sum / nch);
            clips.push(clip_max);
            bps.push(bp.map(|v| v / nch));
        }
    } else {
        let (chunk, _, _) = reader
            .read_chunk_where(|s| s.clipping_ratio <= max_clip && !s.flatline)
            .map_err(|e| DataFusionError::External(Box::new(e)))?;
        if chunk.n_channels() == 0 {
            return Ok(None);
        }
        for (index, start) in neuralsgbd_dsp::signal_window_starts(
            chunk.n_samples_per_channel(),
            dur,
            step,
        )
        .iter()
        .enumerate()
        {
            let ts = chunk.start_device_ts_ns + (*start as f64 * 1e9 / rate) as i64;
            if let Some(min_ts) = pushdown.min_device_ts_ns {
                if ts < min_ts {
                    continue;
                }
            }
            if let Some(max_ts) = pushdown.max_device_ts_ns {
                if ts > max_ts {
                    break;
                }
            }
            let mut rms_sum = 0.0;
            let mut bp = [0.0; 5];
            let mut clip_max = 0.0f64;
            for c in 0..chunk.n_channels() {
                let st = neuralsgbd_dsp::window_channel_stats(&chunk.channel(c)[*start..start + dur], rate);
                rms_sum += st.rms;
                clip_max = clip_max.max(st.clipping_ratio);
                for b in 0..5 {
                    bp[b] += st.bandpower[b];
                }
            }
            let nch = chunk.n_channels() as f64;
            sess.push(seg.session_id.clone());
            files.push(seg.file_name.clone());
            wi.push(index as u64);
            starts.push(*start as u64);
            tss.push(ts);
            chs.push(chunk.n_channels() as u64);
            rmss.push(rms_sum / nch);
            clips.push(clip_max);
            bps.push(bp.map(|v| v / nch));
        }
    }
    if sess.is_empty() {
        return Ok(None);
    }
    let col = |i: usize| Float64Array::from(bps.iter().map(|b| b[i]).collect::<Vec<_>>());
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(StringArray::from(sess)),
            Arc::new(StringArray::from(files)),
            Arc::new(UInt64Array::from(wi)),
            Arc::new(UInt64Array::from(starts)),
            Arc::new(Int64Array::from(tss)),
            Arc::new(UInt64Array::from(chs)),
            Arc::new(Float64Array::from(rmss)),
            Arc::new(Float64Array::from(clips)),
            Arc::new(col(0)),
            Arc::new(col(1)),
            Arc::new(col(2)),
            Arc::new(col(3)),
            Arc::new(col(4)),
        ],
    )?;
    Ok(Some(batch))
}

// ---------------- signal (amostra a amostra) ----------------

#[derive(Debug)]
struct SignalProvider {
    db: PathBuf,
    schema: SchemaRef,
}

impl SignalProvider {
    fn new(db: PathBuf) -> Self {
        let schema = Arc::new(Schema::new(vec![
            field("session_id", DataType::Utf8),
            field("segment_file", DataType::Utf8),
            field("channel_name", DataType::Utf8),
            field("sample_idx", DataType::UInt64),
            field("device_ts_ns", DataType::Int64),
            field("ingest_ts_ns", DataType::Int64),
            field("value_uv", DataType::Int32),
        ]));
        Self { db, schema }
    }
}

#[async_trait]
impl TableProvider for SignalProvider {
    fn as_any(&self) -> &dyn Any {
        self
    }
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
    fn table_type(&self) -> TableType {
        TableType::Base
    }
    async fn scan(
        &self,
        _state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        let pushdown = ScanPushdown::from_filters(filters);
        let segments = load_matching_segments(&self.db, &pushdown)?;
        // Só aplica `limit` direto no scan quando não há filtros residuais além dos empurrados
        let scan_limit = if filters.is_empty() { limit } else { None };
        Ok(Arc::new(SegmentStreamExec::new(
            self.db.clone(),
            StreamKind::Signal,
            segments,
            self.schema.clone(),
            projection,
            pushdown,
            scan_limit,
        )?))
    }
    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> DFResult<Vec<TableProviderFilterPushDown>> {
        Ok(vec![TableProviderFilterPushDown::Inexact; filters.len()])
    }
}

// ---------------- signal_windows (DSP pushdown) ----------------

#[derive(Debug)]
struct WindowsProvider {
    db: PathBuf,
    schema: SchemaRef,
    duration_s: f64,
    step_s: f64,
    max_clipping: f64,
}

impl WindowsProvider {
    fn new(db: PathBuf) -> Self {
        let schema = Arc::new(Schema::new(vec![
            field("session_id", DataType::Utf8),
            field("segment_file", DataType::Utf8),
            field("window_index", DataType::UInt64),
            field("start_sample", DataType::UInt64),
            field("start_device_ts_ns", DataType::Int64),
            field("channels_used", DataType::UInt64),
            field("mean_rms", DataType::Float64),
            field("max_clipping_ratio", DataType::Float64),
            field("bandpower_delta", DataType::Float64),
            field("bandpower_theta", DataType::Float64),
            field("bandpower_alpha", DataType::Float64),
            field("bandpower_beta", DataType::Float64),
            field("bandpower_gamma", DataType::Float64),
        ]));
        Self { db, schema, duration_s: 1.0, step_s: 1.0, max_clipping: 0.01 }
    }

    fn new_with_params(db: PathBuf, duration_s: f64, step_s: f64) -> Self {
        let mut p = Self::new(db);
        p.duration_s = duration_s;
        p.step_s = step_s;
        p
    }
}

#[async_trait]
impl TableProvider for WindowsProvider {
    fn as_any(&self) -> &dyn Any {
        self
    }
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
    fn table_type(&self) -> TableType {
        TableType::Base
    }
    async fn scan(
        &self,
        _state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        let pushdown = ScanPushdown::from_filters(filters);
        let segments = load_matching_segments(&self.db, &pushdown)?;
        let scan_limit = if filters.is_empty() { limit } else { None };
        Ok(Arc::new(SegmentStreamExec::new(
            self.db.clone(),
            StreamKind::Windows {
                duration_s: self.duration_s,
                step_s: self.step_s,
                max_clipping: self.max_clipping,
            },
            segments,
            self.schema.clone(),
            projection,
            pushdown,
            scan_limit,
        )?))
    }
    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> DFResult<Vec<TableProviderFilterPushDown>> {
        Ok(vec![TableProviderFilterPushDown::Inexact; filters.len()])
    }
}

// ---------------- catálogo como MemTables ----------------

fn memtable(schema: Schema, cols: Vec<Arc<dyn datafusion::arrow::array::Array>>) -> DFResult<MemTable> {
    let schema = Arc::new(schema);
    let batch = RecordBatch::try_new(schema.clone(), cols)?;
    MemTable::try_new(schema, vec![vec![batch]])
}

fn catalog_tables(db: &PathBuf) -> DFResult<Vec<(&'static str, MemTable)>> {
    let cat = Catalog::open(db).map_err(|e| DataFusionError::External(Box::new(e)))?;
    let mut out = Vec::new();

    let subs = cat.list_subjects().map_err(|e| DataFusionError::External(Box::new(e)))?;
    out.push((
        "subjects",
        memtable(
            Schema::new(vec![
                field("subject_id", DataType::Utf8),
                field("label", DataType::Utf8),
                field("protocol", DataType::Utf8),
            ]),
            vec![
                Arc::new(StringArray::from(subs.iter().map(|s| s.subject_id.clone()).collect::<Vec<_>>())),
                Arc::new(StringArray::from(subs.iter().map(|s| s.label.clone()).collect::<Vec<_>>())),
                Arc::new(StringArray::from(subs.iter().map(|s| s.protocol.clone()).collect::<Vec<_>>())),
            ],
        )?,
    ));

    let sess = cat.list_sessions().map_err(|e| DataFusionError::External(Box::new(e)))?;
    out.push((
        "sessions",
        memtable(
            Schema::new(vec![
                field("session_id", DataType::Utf8),
                field("subject_id", DataType::Utf8),
                field("rig_id", DataType::Utf8),
                field("protocol", DataType::Utf8),
                field("sample_rate_hz", DataType::Float64),
            ]),
            vec![
                Arc::new(StringArray::from(sess.iter().map(|s| s.session_id.clone()).collect::<Vec<_>>())),
                Arc::new(StringArray::from(sess.iter().map(|s| s.subject_id.clone()).collect::<Vec<_>>())),
                Arc::new(StringArray::from(sess.iter().map(|s| s.rig_id.clone()).collect::<Vec<_>>())),
                Arc::new(StringArray::from(sess.iter().map(|s| s.protocol.clone()).collect::<Vec<_>>())),
                Arc::new(Float64Array::from(sess.iter().map(|s| s.sample_rate_hz).collect::<Vec<_>>())),
            ],
        )?,
    ));

    let assess = cat.list_assessments(None).map_err(|e| DataFusionError::External(Box::new(e)))?;
    out.push((
        "assessments",
        memtable(
            Schema::new(vec![
                field("subject_id", DataType::Utf8),
                field("scale", DataType::Utf8),
                field("score", DataType::Float64),
                field("assessed_at", DataType::Utf8),
            ]),
            vec![
                Arc::new(StringArray::from(assess.iter().map(|a| a.subject_id.clone()).collect::<Vec<_>>())),
                Arc::new(StringArray::from(assess.iter().map(|a| a.scale.clone()).collect::<Vec<_>>())),
                Arc::new(Float64Array::from(
                    assess.iter().map(|a| a.score.unwrap_or(f64::NAN)).collect::<Vec<_>>(),
                )),
                Arc::new(StringArray::from(assess.iter().map(|a| a.assessed_at.clone()).collect::<Vec<_>>())),
            ],
        )?,
    ));

    let segs = cat.list_segments(None).map_err(|e| DataFusionError::External(Box::new(e)))?;
    out.push((
        "segments",
        memtable(
            Schema::new(vec![
                field("session_id", DataType::Utf8),
                field("subject_id", DataType::Utf8),
                field("file_name", DataType::Utf8),
                field("seq", DataType::Int64),
                field("n_channels", DataType::Int64),
                field("n_samples", DataType::Int64),
                field("bytes_raw", DataType::Int64),
                field("bytes_compressed", DataType::Int64),
            ]),
            vec![
                Arc::new(StringArray::from(segs.iter().map(|s| s.session_id.clone()).collect::<Vec<_>>())),
                Arc::new(StringArray::from(segs.iter().map(|s| s.subject_id.clone()).collect::<Vec<_>>())),
                Arc::new(StringArray::from(segs.iter().map(|s| s.file_name.clone()).collect::<Vec<_>>())),
                Arc::new(Int64Array::from(segs.iter().map(|s| s.seq).collect::<Vec<_>>())),
                Arc::new(Int64Array::from(segs.iter().map(|s| s.n_channels).collect::<Vec<_>>())),
                Arc::new(Int64Array::from(segs.iter().map(|s| s.n_samples).collect::<Vec<_>>())),
                Arc::new(Int64Array::from(segs.iter().map(|s| s.bytes_raw).collect::<Vec<_>>())),
                Arc::new(Int64Array::from(segs.iter().map(|s| s.bytes_compressed).collect::<Vec<_>>())),
            ],
        )?,
    ));

    let units = cat.list_all_units().map_err(|e| DataFusionError::External(Box::new(e)))?;
    out.push((
        "units",
        memtable(
            Schema::new(vec![
                field("unit_id", DataType::Utf8),
                field("session_id", DataType::Utf8),
                field("channel_name", DataType::Utf8),
                field("area", DataType::Utf8),
                field("sorting_quality", DataType::Float64),
            ]),
            vec![
                Arc::new(StringArray::from(units.iter().map(|u| u.unit_id.clone()).collect::<Vec<_>>())),
                Arc::new(StringArray::from(units.iter().map(|u| u.session_id.clone()).collect::<Vec<_>>())),
                Arc::new(StringArray::from(units.iter().map(|u| u.channel_name.clone()).collect::<Vec<_>>())),
                Arc::new(StringArray::from(units.iter().map(|u| u.area.clone()).collect::<Vec<_>>())),
                Arc::new(Float64Array::from(units.iter().map(|u| u.sorting_quality.unwrap_or(f64::NAN)).collect::<Vec<_>>())),
            ],
        )?,
    ));

    let pulses = cat.list_all_pulses().map_err(|e| DataFusionError::External(Box::new(e)))?;
    out.push((
        "stimulation_pulses",
        memtable(
            Schema::new(vec![
                field("session_id", DataType::Utf8),
                field("channel_name", DataType::Utf8),
                field("device_ts_ns", DataType::Int64),
                field("amplitude_uA", DataType::Float64),
                field("freq_hz", DataType::Float64),
            ]),
            vec![
                Arc::new(StringArray::from(pulses.iter().map(|p| p.session_id.clone()).collect::<Vec<_>>())),
                Arc::new(StringArray::from(pulses.iter().map(|p| p.channel_name.clone()).collect::<Vec<_>>())),
                Arc::new(Int64Array::from(pulses.iter().map(|p| p.device_ts_ns).collect::<Vec<_>>())),
                Arc::new(Float64Array::from(pulses.iter().map(|p| p.amplitude_ua.unwrap_or(f64::NAN)).collect::<Vec<_>>())),
                Arc::new(Float64Array::from(pulses.iter().map(|p| p.freq_hz.unwrap_or(f64::NAN)).collect::<Vec<_>>())),
            ],
        )?,
    ));

    let decoders = cat.list_decoders(None).map_err(|e| DataFusionError::External(Box::new(e)))?;
    out.push((
        "decoders",
        memtable(
            Schema::new(vec![
                field("decoder_id", DataType::Utf8),
                field("name", DataType::Utf8),
                field("algorithm", DataType::Utf8),
                field("trained_on_session", DataType::Utf8),
                field("params_json", DataType::Utf8),
            ]),
            vec![
                Arc::new(StringArray::from(decoders.iter().map(|d| d.decoder_id.clone()).collect::<Vec<_>>())),
                Arc::new(StringArray::from(decoders.iter().map(|d| d.name.clone()).collect::<Vec<_>>())),
                Arc::new(StringArray::from(decoders.iter().map(|d| d.algorithm.clone()).collect::<Vec<_>>())),
                Arc::new(StringArray::from(decoders.iter().map(|d| d.trained_on_session.clone()).collect::<Vec<_>>())),
                Arc::new(StringArray::from(decoders.iter().map(|d| d.params_json.clone()).collect::<Vec<_>>())),
            ],
        )?,
    ));

    let health = cat.list_electrode_health(None).map_err(|e| DataFusionError::External(Box::new(e)))?;
    out.push((
        "electrode_health",
        memtable(
            Schema::new(vec![
                field("rig_id", DataType::Utf8),
                field("channel_name", DataType::Utf8),
                field("measured_at", DataType::Utf8),
                field("impedance_kohm", DataType::Float64),
                field("snr_db", DataType::Float64),
                field("status", DataType::Utf8),
            ]),
            vec![
                Arc::new(StringArray::from(health.iter().map(|h| h.rig_id.clone()).collect::<Vec<_>>())),
                Arc::new(StringArray::from(health.iter().map(|h| h.channel_name.clone()).collect::<Vec<_>>())),
                Arc::new(StringArray::from(health.iter().map(|h| h.measured_at.clone()).collect::<Vec<_>>())),
                Arc::new(Float64Array::from(health.iter().map(|h| h.impedance_kohm.unwrap_or(f64::NAN)).collect::<Vec<_>>())),
                Arc::new(Float64Array::from(health.iter().map(|h| h.snr_db.unwrap_or(f64::NAN)).collect::<Vec<_>>())),
                Arc::new(StringArray::from(health.iter().map(|h| h.status.clone()).collect::<Vec<_>>())),
            ],
        )?,
    ));

    let telem = cat.list_telemetry(None).map_err(|e| DataFusionError::External(Box::new(e)))?;
    out.push((
        "device_telemetry",
        memtable(
            Schema::new(vec![
                field("session_id", DataType::Utf8),
                field("device_ts_ns", DataType::Int64),
                field("temp_c", DataType::Float64),
                field("battery_pct", DataType::Float64),
                field("ble_packet_loss", DataType::Float64),
                field("charging_state", DataType::Utf8),
            ]),
            vec![
                Arc::new(StringArray::from(telem.iter().map(|t| t.session_id.clone()).collect::<Vec<_>>())),
                Arc::new(Int64Array::from(telem.iter().map(|t| t.device_ts_ns).collect::<Vec<_>>())),
                Arc::new(Float64Array::from(telem.iter().map(|t| t.temp_c.unwrap_or(f64::NAN)).collect::<Vec<_>>())),
                Arc::new(Float64Array::from(telem.iter().map(|t| t.battery_pct.unwrap_or(f64::NAN)).collect::<Vec<_>>())),
                Arc::new(Float64Array::from(telem.iter().map(|t| t.ble_packet_loss.unwrap_or(f64::NAN)).collect::<Vec<_>>())),
                Arc::new(StringArray::from(telem.iter().map(|t| t.charging_state.clone()).collect::<Vec<_>>())),
            ],
        )?,
    ));

    let phos = cat.list_phosphene_map(None).map_err(|e| DataFusionError::External(Box::new(e)))?;
    out.push((
        "phosphene_map",
        memtable(
            Schema::new(vec![
                field("rig_id", DataType::Utf8),
                field("channel_name", DataType::Utf8),
                field("azimuth_deg", DataType::Float64),
                field("elevation_deg", DataType::Float64),
                field("size_deg", DataType::Float64),
                field("threshold_ua", DataType::Float64),
                field("version", DataType::Int64),
            ]),
            vec![
                Arc::new(StringArray::from(phos.iter().map(|p| p.rig_id.clone()).collect::<Vec<_>>())),
                Arc::new(StringArray::from(phos.iter().map(|p| p.channel_name.clone()).collect::<Vec<_>>())),
                Arc::new(Float64Array::from(phos.iter().map(|p| p.azimuth_deg).collect::<Vec<_>>())),
                Arc::new(Float64Array::from(phos.iter().map(|p| p.elevation_deg).collect::<Vec<_>>())),
                Arc::new(Float64Array::from(phos.iter().map(|p| p.size_deg).collect::<Vec<_>>())),
                Arc::new(Float64Array::from(phos.iter().map(|p| p.threshold_ua).collect::<Vec<_>>())),
                Arc::new(Int64Array::from(phos.iter().map(|p| p.version).collect::<Vec<_>>())),
            ],
        )?,
    ));

    let trials = cat.list_psychophysics_trials(None).map_err(|e| DataFusionError::External(Box::new(e)))?;
    out.push((
        "psychophysics_trials",
        memtable(
            Schema::new(vec![
                field("session_id", DataType::Utf8),
                field("task_type", DataType::Utf8),
                field("correct", DataType::Int64),
                field("reaction_time_ms", DataType::Float64),
                field("bps", DataType::Float64),
                field("phosphene_map_version", DataType::Int64),
            ]),
            vec![
                Arc::new(StringArray::from(trials.iter().map(|t| t.session_id.clone()).collect::<Vec<_>>())),
                Arc::new(StringArray::from(trials.iter().map(|t| t.task_type.clone()).collect::<Vec<_>>())),
                Arc::new(Int64Array::from(trials.iter().map(|t| t.correct.map(|b| if b { 1 } else { 0 }).unwrap_or(-1)).collect::<Vec<_>>())),
                Arc::new(Float64Array::from(trials.iter().map(|t| t.reaction_time_ms.unwrap_or(f64::NAN)).collect::<Vec<_>>())),
                Arc::new(Float64Array::from(trials.iter().map(|t| t.bps.unwrap_or(f64::NAN)).collect::<Vec<_>>())),
                Arc::new(Int64Array::from(trials.iter().map(|t| t.phosphene_map_version.unwrap_or(0)).collect::<Vec<_>>())),
            ],
        )?,
    ));

    let streams = cat.list_streams(None).map_err(|e| DataFusionError::External(Box::new(e)))?;
    out.push((
        "streams",
        memtable(
            Schema::new(vec![
                field("session_id", DataType::Utf8),
                field("name", DataType::Utf8),
                field("modality", DataType::Utf8),
                field("sample_rate_hz", DataType::Float64),
                field("n_channels", DataType::Int64),
            ]),
            vec![
                Arc::new(StringArray::from(streams.iter().map(|s| s.session_id.clone()).collect::<Vec<_>>())),
                Arc::new(StringArray::from(streams.iter().map(|s| s.name.clone()).collect::<Vec<_>>())),
                Arc::new(StringArray::from(streams.iter().map(|s| s.modality.clone()).collect::<Vec<_>>())),
                Arc::new(Float64Array::from(streams.iter().map(|s| s.sample_rate_hz).collect::<Vec<_>>())),
                Arc::new(Int64Array::from(streams.iter().map(|s| s.n_channels).collect::<Vec<_>>())),
            ],
        )?,
    ));

    let evs = cat.list_event_segments(None, None).map_err(|e| DataFusionError::External(Box::new(e)))?;
    out.push((
        "event_segments",
        memtable(
            Schema::new(vec![
                field("session_id", DataType::Utf8),
                field("kind", DataType::Utf8),
                field("seq", DataType::Int64),
                field("item_count", DataType::Int64),
                field("max_shannon_k", DataType::Float64),
                field("any_unsafe", DataType::Int64),
            ]),
            vec![
                Arc::new(StringArray::from(evs.iter().map(|e| e.session_id.clone()).collect::<Vec<_>>())),
                Arc::new(StringArray::from(evs.iter().map(|e| e.kind.clone()).collect::<Vec<_>>())),
                Arc::new(Int64Array::from(evs.iter().map(|e| e.seq).collect::<Vec<_>>())),
                Arc::new(Int64Array::from(evs.iter().map(|e| e.item_count).collect::<Vec<_>>())),
                Arc::new(Float64Array::from(evs.iter().map(|e| e.max_shannon_k.unwrap_or(f64::NAN)).collect::<Vec<_>>())),
                Arc::new(Int64Array::from(evs.iter().map(|e| if e.any_unsafe { 1 } else { 0 }).collect::<Vec<_>>())),
            ],
        )?,
    ));
    Ok(out)
}

// ---------------- UDAF bandpower ----------------

use datafusion::arrow::array::{Array, Float32Array, ListArray};
use datafusion::logical_expr::{
    AggregateUDFImpl, Signature, Volatility,
};
use datafusion::scalar::ScalarValue;
use datafusion_expr_common::accumulator::Accumulator;
use std::fmt;

#[derive(Debug)]
struct BandpowerAccumulator {
    values: Vec<f32>,
    rate: f64,
    lo: f64,
    hi: f64,
}

impl BandpowerAccumulator {
    fn new() -> Self {
        Self { values: Vec::new(), rate: 0.0, lo: 1.0, hi: 30.0 }
    }
}

impl Accumulator for BandpowerAccumulator {
    fn update_batch(&mut self, values: &[datafusion::arrow::array::ArrayRef]) -> Result<(), datafusion::error::DataFusionError> {
        if let Some(a) = values[0].as_any().downcast_ref::<Int32Array>() {
            for i in 0..a.len() {
                if !a.is_null(i) {
                    self.values.push(a.value(i) as f32);
                }
            }
        } else if let Some(a) = values[0].as_any().downcast_ref::<Float64Array>() {
            for i in 0..a.len() {
                if !a.is_null(i) {
                    self.values.push(a.value(i) as f32);
                }
            }
        } else if let Some(a) = values[0].as_any().downcast_ref::<Float32Array>() {
            for i in 0..a.len() {
                if !a.is_null(i) {
                    self.values.push(a.value(i));
                }
            }
        } else if let Some(a) = values[0].as_any().downcast_ref::<datafusion::arrow::array::Int16Array>() {
            for i in 0..a.len() {
                if !a.is_null(i) {
                    self.values.push(a.value(i) as f32);
                }
            }
        }
        for (slot, arr) in [(0, &values[1]), (1, &values[2]), (2, &values[3])] {
            if let Some(a) = arr.as_any().downcast_ref::<Float64Array>() {
                if !a.is_empty() && !a.is_null(0) {
                    match slot {
                        0 => self.rate = a.value(0),
                        1 => self.lo = a.value(0),
                        _ => self.hi = a.value(0),
                    }
                }
            }
        }
        Ok(())
    }

    fn evaluate(&mut self) -> Result<ScalarValue, datafusion::error::DataFusionError> {
        if self.values.is_empty() || self.rate <= 0.0 {
            return Ok(ScalarValue::Float64(None));
        }
        Ok(ScalarValue::Float64(Some(neuralsgbd_dsp::bandpower(
            &self.values, self.rate, self.lo, self.hi,
        ))))
    }

    fn size(&self) -> usize {
        std::mem::size_of::<Self>() + self.values.capacity() * std::mem::size_of::<f32>()
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>, datafusion::error::DataFusionError> {
        let scalars: Vec<ScalarValue> = self.values.iter().map(|&v| ScalarValue::Float32(Some(v))).collect();
        Ok(vec![
            ScalarValue::List(ScalarValue::new_list(&scalars, &DataType::Float32, false)),
            ScalarValue::Float64(Some(self.rate)),
            ScalarValue::Float64(Some(self.lo)),
            ScalarValue::Float64(Some(self.hi)),
        ])
    }

    fn merge_batch(&mut self, states: &[datafusion::arrow::array::ArrayRef]) -> Result<(), datafusion::error::DataFusionError> {
        if let Some(list) = states[0].as_any().downcast_ref::<ListArray>() {
            for row in 0..list.len() {
                if list.is_null(row) {
                    continue;
                }
                let inner = list.value(row);
                if let Some(a) = inner.as_any().downcast_ref::<Float32Array>() {
                    for i in 0..a.len() {
                        if !a.is_null(i) {
                            self.values.push(a.value(i));
                        }
                    }
                }
            }
        }
        for (k, slot) in [(1usize, &mut self.rate), (2, &mut self.lo), (3, &mut self.hi)] {
            if let Some(a) = states[k].as_any().downcast_ref::<Float64Array>() {
                if !a.is_empty() && !a.is_null(0) {
                    *slot = a.value(0);
                }
            }
        }
        Ok(())
    }
}

/// Agregado `car_mean(v)`: média por grupo — base do RE_REFERENCE em SQL:
/// `v - car_mean(v) OVER (PARTITION BY session_id, segment_file, sample_idx)`.
#[derive(Debug)]
struct CarMeanAccumulator {
    sum: f64,
    count: u64,
}

impl Accumulator for CarMeanAccumulator {
    fn update_batch(&mut self, values: &[datafusion::arrow::array::ArrayRef]) -> Result<(), datafusion::error::DataFusionError> {
        if let Some(a) = values[0].as_any().downcast_ref::<Int32Array>() {
            for i in 0..a.len() {
                if !a.is_null(i) {
                    self.sum += a.value(i) as f64;
                    self.count += 1;
                }
            }
        }
        Ok(())
    }
    fn evaluate(&mut self) -> Result<ScalarValue, datafusion::error::DataFusionError> {
        if self.count == 0 {
            Ok(ScalarValue::Float64(None))
        } else {
            Ok(ScalarValue::Float64(Some(self.sum / self.count as f64)))
        }
    }
    fn size(&self) -> usize {
        std::mem::size_of::<Self>()
    }
    fn state(&mut self) -> Result<Vec<ScalarValue>, datafusion::error::DataFusionError> {
        Ok(vec![
            ScalarValue::Float64(Some(self.sum)),
            ScalarValue::Int64(Some(self.count as i64)),
        ])
    }
    fn merge_batch(&mut self, states: &[datafusion::arrow::array::ArrayRef]) -> Result<(), datafusion::error::DataFusionError> {
        if let Some(a) = states[0].as_any().downcast_ref::<Float64Array>() {
            for i in 0..a.len() {
                if !a.is_null(i) {
                    self.sum += a.value(i);
                }
            }
        }
        if let Some(a) = states[1].as_any().downcast_ref::<Int64Array>() {
            for i in 0..a.len() {
                if !a.is_null(i) {
                    self.count += a.value(i) as u64;
                }
            }
        }
        Ok(())
    }
}

struct CarMeanGroups {
    sums: Vec<f64>,
    counts: Vec<u64>,
}

impl CarMeanGroups {
    fn ensure(&mut self, n: usize) {
        if self.sums.len() < n {
            self.sums.resize(n, 0.0);
            self.counts.resize(n, 0);
        }
    }
}

impl datafusion_expr_common::groups_accumulator::GroupsAccumulator for CarMeanGroups {
    fn size(&self) -> usize {
        std::mem::size_of::<Self>() + (self.sums.capacity() * 8 + self.counts.capacity() * 8)
    }

    fn update_batch(
        &mut self,
        values: &[datafusion::arrow::array::ArrayRef],
        group_indices: &[usize],
        opt_filter: Option<&datafusion::arrow::array::BooleanArray>,
        total_num_groups: usize,
    ) -> datafusion::error::Result<()> {
        self.ensure(total_num_groups);
        if let Some(a) = values[0].as_any().downcast_ref::<Int32Array>() {
            for (i, &g) in group_indices.iter().enumerate() {
                if opt_filter.is_some_and(|f| !f.value(i)) || a.is_null(i) {
                    continue;
                }
                self.sums[g] += a.value(i) as f64;
                self.counts[g] += 1;
            }
        }
        Ok(())
    }

    fn evaluate(
        &mut self,
        emit_to: datafusion_expr_common::groups_accumulator::EmitTo,
    ) -> datafusion::error::Result<datafusion::arrow::array::ArrayRef> {
        use datafusion_expr_common::groups_accumulator::EmitTo;
        let n = match emit_to {
            EmitTo::All => self.sums.len(),
            EmitTo::First(n) => n.min(self.sums.len()),
        };
        let out_sums: Vec<f64> = self.sums.drain(..n).collect();
        let out_counts: Vec<u64> = self.counts.drain(..n).collect();
        let arr: Float64Array = out_sums.iter().zip(out_counts.iter())
            .map(|(&s, &c)| if c == 0 { None } else { Some(s / c as f64) })
            .collect();
        Ok(Arc::new(arr))
    }

    fn state(
        &mut self,
        emit_to: datafusion_expr_common::groups_accumulator::EmitTo,
    ) -> datafusion::error::Result<Vec<datafusion::arrow::array::ArrayRef>> {
        use datafusion_expr_common::groups_accumulator::EmitTo;
        let n = match emit_to {
            EmitTo::All => self.sums.len(),
            EmitTo::First(n) => n.min(self.sums.len()),
        };
        let sums: Vec<f64> = self.sums.drain(..n).collect();
        let counts: Vec<u64> = self.counts.drain(..n).collect();
        Ok(vec![
            Arc::new(Float64Array::from(sums)),
            Arc::new(datafusion::arrow::array::Int64Array::from(
                counts.iter().map(|&c| c as i64).collect::<Vec<_>>())),
        ])
    }

    fn merge_batch(
        &mut self,
        values: &[datafusion::arrow::array::ArrayRef],
        group_indices: &[usize],
        opt_filter: Option<&datafusion::arrow::array::BooleanArray>,
        total_num_groups: usize,
    ) -> datafusion::error::Result<()> {
        self.ensure(total_num_groups);
        if let Some(sums) = values[0].as_any().downcast_ref::<Float64Array>() {
            if let Some(counts) = values[1].as_any().downcast_ref::<datafusion::arrow::array::Int64Array>() {
                for (i, &g) in group_indices.iter().enumerate() {
                    if opt_filter.is_some_and(|f| !f.value(i)) {
                        continue;
                    }
                    if !sums.is_null(i) {
                        self.sums[g] += sums.value(i);
                    }
                    if !counts.is_null(i) {
                        self.counts[g] += counts.value(i) as u64;
                    }
                }
            }
        }
        Ok(())
    }
}

impl fmt::Debug for CarMeanGroups {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CarMeanGroups").field("groups", &self.sums.len()).finish()
    }
}

#[derive(Debug)]
struct CarMeanUdf {
    signature: Signature,
}

impl CarMeanUdf {
    fn new() -> Self {
        Self { signature: Signature::exact(vec![DataType::Int32], Volatility::Immutable) }
    }
}

impl fmt::Display for CarMeanUdf {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.name())
    }
}

impl AggregateUDFImpl for CarMeanUdf {
    fn as_any(&self) -> &dyn Any {
        self
    }
    fn name(&self) -> &str {
        "car_mean"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, _arg_types: &[DataType]) -> datafusion::error::Result<DataType> {
        Ok(DataType::Float64)
    }
    fn accumulator(
        &self,
        _args: datafusion_functions_aggregate_common::accumulator::AccumulatorArgs,
    ) -> datafusion::error::Result<Box<dyn Accumulator>> {
        Ok(Box::new(CarMeanAccumulator { sum: 0.0, count: 0 }))
    }
    fn state_fields(
        &self,
        args: datafusion_functions_aggregate_common::accumulator::StateFieldsArgs,
    ) -> datafusion::error::Result<Vec<Field>> {
        Ok(vec![
            Field::new(format!("{}_sum", args.name), DataType::Float64, true),
            Field::new(format!("{}_count", args.name), DataType::Int64, true),
        ])
    }
    fn groups_accumulator_supported(
        &self,
        _args: datafusion_functions_aggregate_common::accumulator::AccumulatorArgs,
    ) -> bool {
        true
    }
    fn create_groups_accumulator(
        &self,
        _args: datafusion_functions_aggregate_common::accumulator::AccumulatorArgs,
    ) -> datafusion::error::Result<Box<dyn datafusion_expr_common::groups_accumulator::GroupsAccumulator>> {
        Ok(Box::new(CarMeanGroups { sums: Vec::new(), counts: Vec::new() }))
    }
    fn order_sensitivity(&self) -> datafusion::logical_expr::utils::AggregateOrderSensitivity {
        datafusion::logical_expr::utils::AggregateOrderSensitivity::Insensitive
    }
}

#[derive(Debug)]
struct BandpowerUdf {
    signature: Signature,
}

impl BandpowerUdf {
    fn new() -> Self {
        use datafusion::logical_expr::TypeSignature;
        Self {
            signature: Signature::one_of(
                vec![
                    TypeSignature::Exact(vec![DataType::Int32, DataType::Float64, DataType::Float64, DataType::Float64]),
                    TypeSignature::Exact(vec![DataType::Float64, DataType::Float64, DataType::Float64, DataType::Float64]),
                    TypeSignature::Exact(vec![DataType::Float32, DataType::Float64, DataType::Float64, DataType::Float64]),
                    TypeSignature::Exact(vec![DataType::Int16, DataType::Float64, DataType::Float64, DataType::Float64]),
                ],
                Volatility::Immutable,
            ),
        }
    }
}

impl fmt::Display for BandpowerUdf {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.name())
    }
}

impl AggregateUDFImpl for BandpowerUdf {
    fn as_any(&self) -> &dyn Any {
        self
    }
    fn name(&self) -> &str {
        "bandpower"
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, _arg_types: &[DataType]) -> datafusion::error::Result<DataType> {
        Ok(DataType::Float64)
    }
    fn accumulator(
        &self,
        _args: datafusion_functions_aggregate_common::accumulator::AccumulatorArgs,
    ) -> datafusion::error::Result<Box<dyn Accumulator>> {
        Ok(Box::new(BandpowerAccumulator::new()))
    }
    fn state_fields(
        &self,
        args: datafusion_functions_aggregate_common::accumulator::StateFieldsArgs,
    ) -> datafusion::error::Result<Vec<Field>> {
        let list_field = Field::new_list_field(DataType::Float32, false);
        Ok(vec![
            Field::new(format!("{}_values", args.name), DataType::List(list_field.into()), true),
            Field::new(format!("{}_rate", args.name), DataType::Float64, true),
            Field::new(format!("{}_lo", args.name), DataType::Float64, true),
            Field::new(format!("{}_hi", args.name), DataType::Float64, true),
        ])
    }
}

/// Executa SQL sobre o banco via DataFusion e retorna o resultado formatado
/// como tabela texto (estilo `duckdb`/`psql`).
pub fn build_context(db: &PathBuf) -> Result<SessionContext> {
    build_context_params(db, 1.0, 1.0)
}

pub fn build_context_params(db: &PathBuf, win_duration_s: f64, win_step_s: f64) -> Result<SessionContext> {
    let ctx = SessionContext::new();
    for (name, table) in catalog_tables(db).context("materializar catálogo")? {
        ctx.register_table(name, Arc::new(table))?;
    }
    ctx.register_table("signal", Arc::new(SignalProvider::new(db.clone())))?;
    ctx.register_table(
        "signal_windows",
        Arc::new(WindowsProvider::new_with_params(db.clone(), win_duration_s, win_step_s)),
    )?;
    ctx.register_udaf(datafusion::logical_expr::AggregateUDF::new_from_impl(BandpowerUdf::new()));
    ctx.register_udaf(datafusion::logical_expr::AggregateUDF::new_from_impl(CarMeanUdf::new()));
    Ok(ctx)
}

/// Traduz a forma literal `SIGNAL_WINDOWS('sess', duration=>'4s', step=>'1s')`
/// (UDTF da proposta NeuroSQL) p/ a tabela `signal_windows` parametrizada.
/// DataFusion 44 não tem UDTF estável; tradução na camada SQL (Fase 4b).
/// Retorna (sql_reescrito, (duration_s, step_s)).
pub fn translate_signal_windows(query: &str) -> (String, (f64, f64)) {
    let upper = query.to_ascii_uppercase();
    let Some(start) = upper.find("SIGNAL_WINDOWS(") else {
        return (query.to_string(), (1.0, 1.0));
    };
    let args_start = start + "SIGNAL_WINDOWS(".len();
    // fecha parêntese correspondente (respeitando aspas simples)
    let bytes = query.as_bytes();
    let (mut depth, mut in_q, mut end) = (0i32, false, None);
    for i in args_start..bytes.len() {
        match bytes[i] {
            b'\'' => in_q = !in_q,
            b'(' if !in_q => depth += 1,
            b')' if !in_q => {
                if depth == 0 {
                    end = Some(i);
                    break;
                }
                depth -= 1;
            }
            _ => {}
        }
    }
    let Some(end) = end else {
        return (query.to_string(), (1.0, 1.0));
    };
    let inside = &query[args_start..end];
    let mut session: Option<String> = None;
    let (mut dur, mut step) = (1.0f64, 1.0f64);
    let parse_dur = |tok: &str| -> f64 {
        let t = tok.trim().trim_matches('\'').trim();
        if let Some(ms) = t.strip_suffix("ms") {
            ms.parse::<f64>().map(|v| v / 1000.0).unwrap_or(1.0)
        } else if let Some(s) = t.strip_suffix('s') {
            s.parse::<f64>().unwrap_or(1.0)
        } else {
            t.parse::<f64>().unwrap_or(1.0)
        }
    };
    for raw in inside.split(',') {
        let tok = raw.trim();
        if tok.is_empty() {
            continue;
        }
        let lower = tok.to_ascii_lowercase();
        if lower.starts_with("duration") {
            if let Some(v) = tok.split("=>").nth(1).or_else(|| tok.split('=').nth(1)) {
                dur = parse_dur(v);
            }
        } else if lower.starts_with("step") {
            if let Some(v) = tok.split("=>").nth(1).or_else(|| tok.split('=').nth(1)) {
                step = parse_dur(v);
            }
        } else if session.is_none() {
            let name = tok.trim_matches('\'').trim();
            if !name.is_empty() && !name.chars().all(|c| c.is_ascii_digit()) {
                session = Some(name.replace('\'', "''"));
            }
        }
    }
    let replacement = match &session {
        Some(s) => format!("(SELECT * FROM signal_windows WHERE session_id = '{s}')"),
        None => "signal_windows".to_string(),
    };
    let rewritten = format!("{}{}{}", &query[..start], replacement, &query[end + 1..]);
    (rewritten, (dur, step))
}

pub async fn run_sql(db: &PathBuf, query: &str) -> Result<String> {
    let (rewritten, (win_dur, win_step)) = translate_signal_windows(query);
    let ctx = build_context_params(db, win_dur, win_step)?;
    let query = rewritten.as_str();
    let batches = ctx.sql(query).await.context("planejar SQL")?.collect().await.context("executar SQL")?;
    Ok(batches_to_string(&batches))
}

// ---------------- Arrow Flight SQL ----------------

pub struct NsdbFlightSql {
    ctx: SessionContext,
    db: PathBuf,
}

impl NsdbFlightSql {
    pub fn new(db: &PathBuf) -> Result<Self> {
        Ok(Self { ctx: build_context(db)?, db: db.clone() })
    }
}

#[allow(deprecated)]
fn flight_info_for(schema: SchemaRef, ticket_any: Vec<u8>, descriptor: arrow_flight::FlightDescriptor) -> tonic::Response<arrow_flight::FlightInfo> {
    let schema_bytes = {
        arrow_flight::utils::flight_data_from_arrow_schema(
            &schema,
            &datafusion::arrow::ipc::writer::IpcWriteOptions::default(),
        )
        .data_header
    };
    tonic::Response::new(arrow_flight::FlightInfo {
        schema: schema_bytes,
        flight_descriptor: Some(descriptor),
        endpoint: vec![arrow_flight::FlightEndpoint {
            ticket: Some(arrow_flight::Ticket {
                ticket: prost::bytes::Bytes::copy_from_slice(&ticket_any),
            }),
            location: vec![],
            expiration_time: None,
            app_metadata: prost::bytes::Bytes::new(),
        }],
        total_records: -1,
        total_bytes: -1,
        ordered: true,
        app_metadata: prost::bytes::Bytes::new(),
    })
}

fn flight_stream(batches: Vec<RecordBatch>) -> Pin<Box<dyn futures::Stream<Item = std::result::Result<arrow_flight::FlightData, tonic::Status>> + Send>> {
    let stream = futures::stream::iter(batches.into_iter().map(Ok));
    let encoder = arrow_flight::encode::FlightDataEncoderBuilder::new().build(stream);
    let mapped = futures::StreamExt::map(encoder, |r| r.map_err(|e| tonic::Status::internal(e.to_string())));
    Box::pin(mapped)
}

fn tables_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        field("catalog_name", DataType::Utf8),
        field("db_schema_name", DataType::Utf8),
        field("table_name", DataType::Utf8),
        field("table_type", DataType::Utf8),
        field("remarks", DataType::Utf8),
    ]))
}

fn sql_info_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        field("info_name", DataType::Int32),
        field("info_value", DataType::Utf8),
    ]))
}

type Pin<T> = std::pin::Pin<T>;

fn utf8_batch(schema: &SchemaRef, rows: Vec<Vec<String>>) -> RecordBatch {
    let cols: Vec<Arc<dyn datafusion::arrow::array::Array>> = (0..schema.fields().len())
        .map(|i| Arc::new(StringArray::from(rows.iter().map(|r| r[i].clone()).collect::<Vec<_>>())) as Arc<dyn datafusion::arrow::array::Array>)
        .collect();
    RecordBatch::try_new(schema.clone(), cols).expect("batch de metadados")
}

const NSDB_CATALOG: &str = "nsdb";
const NSDB_SCHEMA: &str = "public";
const NSDB_TABLES: [&str; 15] = [
    "subjects", "sessions", "assessments", "segments", "signal", "signal_windows",
    "units", "stimulation_pulses", "decoders",
    "electrode_health", "device_telemetry", "phosphene_map", "psychophysics_trials", "streams", "event_segments",
];

fn live_subscribe_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        field("seq", DataType::UInt64),
        field("device_ts_ns", DataType::Int64),
        field("ingest_ts_ns", DataType::Int64),
        field("n_channels", DataType::Int32),
        field("n_samples", DataType::Int32),
        field("mean_rms", DataType::Float64),
    ]))
}

/// Reconhece `SUBSCRIBE <session_id> [LIMIT N]` para streaming contínuo no Flight SQL.
fn parse_subscribe_stmt(query: &str) -> Option<(String, Option<usize>)> {
    let trimmed = query.trim().trim_end_matches(';').trim();
    let mut parts = trimmed.split_whitespace();
    if !parts.next()?.eq_ignore_ascii_case("SUBSCRIBE") {
        return None;
    }
    let session = parts.next()?.trim_matches('\'').trim_matches('"').to_string();
    let mut limit = None;
    if let Some(kw) = parts.next() {
        if kw.eq_ignore_ascii_case("LIMIT") {
            limit = parts.next().and_then(|n| n.parse().ok());
        }
    }
    Some((session, limit))
}

#[async_trait::async_trait]
impl arrow_flight::sql::server::FlightSqlService for NsdbFlightSql {
    type FlightService = Self;

    async fn get_flight_info_statement(
        &self,
        query: arrow_flight::sql::CommandStatementQuery,
        request: tonic::Request<arrow_flight::FlightDescriptor>,
    ) -> std::result::Result<tonic::Response<arrow_flight::FlightInfo>, tonic::Status> {
        let schema: SchemaRef = if parse_subscribe_stmt(&query.query).is_some() {
            live_subscribe_schema()
        } else {
            let df = self.ctx.sql(&query.query).await
                .map_err(|e| tonic::Status::internal(e.to_string()))?;
            df.schema().clone().into()
        };
        #[allow(deprecated)] // SchemaAsIpc é privado na arrow-flight 53
        let schema_bytes = arrow_flight::utils::flight_data_from_arrow_schema(
            &schema,
            &datafusion::arrow::ipc::writer::IpcWriteOptions::default(),
        )
        .data_header;
        let ticket_msg = arrow_flight::sql::TicketStatementQuery {
            statement_handle: prost::bytes::Bytes::copy_from_slice(query.query.as_bytes()),
        };
        // O ticket carrega um `Any` protobuf (não a mensagem crua) — mesmo
        // formato que o cliente usa em `as_any().encode_to_vec()`.
        let ticket_bytes = {
            use arrow_flight::sql::ProstMessageExt as _;
        use prost::Message as _;
            ticket_msg.as_any().encode_to_vec()
        };
        let info = arrow_flight::FlightInfo {
            schema: schema_bytes,
            flight_descriptor: request.into_inner().into(),
            endpoint: vec![arrow_flight::FlightEndpoint {
                ticket: Some(arrow_flight::Ticket {
                    ticket: prost::bytes::Bytes::copy_from_slice(&ticket_bytes),
                }),
                location: vec![],
                expiration_time: None,
                app_metadata: prost::bytes::Bytes::new(),
            }],
            total_records: -1,
            total_bytes: -1,
            ordered: true,
            app_metadata: prost::bytes::Bytes::new(),
        };
        Ok(tonic::Response::new(info))
    }

    async fn do_get_statement(
        &self,
        ticket: arrow_flight::sql::TicketStatementQuery,
        _request: tonic::Request<arrow_flight::Ticket>,
    ) -> std::result::Result<
        tonic::Response<<Self as arrow_flight::flight_service_server::FlightService>::DoGetStream>,
        tonic::Status,
    > {
        let query = String::from_utf8(ticket.statement_handle.to_vec())
            .map_err(|e| tonic::Status::invalid_argument(e.to_string()))?;
        // Streaming closed-loop contínuo via LiveHub (`SUBSCRIBE <sess> [LIMIT N]`)
        if let Some((session, limit)) = parse_subscribe_stmt(&query) {
            let schema = live_subscribe_schema();
            let ring = neuralsgbd_storage::LiveHub::global().ring_for(&session);
            let stream = futures::stream::unfold((0u64, 0usize), move |(next_seq, emitted)| {
                let ring = ring.clone();
                let schema = schema.clone();
                async move {
                    if let Some(max) = limit {
                        if emitted >= max {
                            return None;
                        }
                    }
                    let frames = tokio::task::spawn_blocking(move || {
                        ring.wait_since(next_seq, std::time::Duration::from_millis(500))
                    })
                    .await
                    .unwrap_or_default();
                    if frames.is_empty() {
                        // Mantém o stream vivo emitindo batch vazio se sem limite; encerra se limite atingido
                        let empty = RecordBatch::new_empty(schema);
                        return Some((Ok(empty), (next_seq, emitted)));
                    }
                    let take = limit.map(|m| m.saturating_sub(emitted)).unwrap_or(frames.len());
                    let slice = &frames[..frames.len().min(take)];
                    let new_next = slice.last().map(|f| f.seq + 1).unwrap_or(next_seq);
                    let seqs: Vec<u64> = slice.iter().map(|f| f.seq).collect();
                    let devs: Vec<i64> = slice.iter().map(|f| f.device_ts_ns).collect();
                    let ings: Vec<i64> = slice.iter().map(|f| f.ingest_ts_ns).collect();
                    let nchs: Vec<i32> = slice.iter().map(|f| f.n_channels as i32).collect();
                    let nss: Vec<i32> = slice.iter().map(|f| f.n_samples as i32).collect();
                    let rmss: Vec<f64> = slice
                        .iter()
                        .map(|f| {
                            let n = f.data.len().max(1) as f64;
                            (f.data.iter().map(|&x| (x as f64).powi(2)).sum::<f64>() / n).sqrt()
                        })
                        .collect();
                    let batch = RecordBatch::try_new(
                        schema,
                        vec![
                            Arc::new(UInt64Array::from(seqs)),
                            Arc::new(Int64Array::from(devs)),
                            Arc::new(Int64Array::from(ings)),
                            Arc::new(Int32Array::from(nchs)),
                            Arc::new(Int32Array::from(nss)),
                            Arc::new(Float64Array::from(rmss)),
                        ],
                    )
                    .map_err(|e| arrow_flight::error::FlightError::ExternalError(Box::new(e)));
                    Some((batch, (new_next, emitted + slice.len())))
                }
            });
            let encoder = arrow_flight::encode::FlightDataEncoderBuilder::new().build(stream);
            let mapped = futures::StreamExt::map(encoder, |r| {
                r.map_err(|e| tonic::Status::internal(e.to_string()))
            });
            return Ok(tonic::Response::new(Box::pin(mapped)));
        }
        let (rewritten, (win_dur, win_step)) = translate_signal_windows(&query);
        let ctx = build_context_params(&self.db, win_dur, win_step)
            .map_err(|e| tonic::Status::internal(e.to_string()))?;
        let df = ctx.sql(&rewritten).await
            .map_err(|e| tonic::Status::internal(e.to_string()))?;
        let batches = df.collect().await
            .map_err(|e| tonic::Status::internal(e.to_string()))?;
        let stream = futures::stream::iter(batches.into_iter().map(Ok));
        let encoder = arrow_flight::encode::FlightDataEncoderBuilder::new().build(stream);
        let mapped = futures::StreamExt::map(encoder, |r| {
            r.map_err(|e| tonic::Status::internal(e.to_string()))
        });
        Ok(tonic::Response::new(Box::pin(mapped)))
    }

    async fn get_flight_info_catalogs(
        &self,
        _query: arrow_flight::sql::CommandGetCatalogs,
        request: tonic::Request<arrow_flight::FlightDescriptor>,
    ) -> std::result::Result<tonic::Response<arrow_flight::FlightInfo>, tonic::Status> {
        use arrow_flight::sql::ProstMessageExt as _;
        use prost::Message as _;
        let schema = Arc::new(Schema::new(vec![field("catalog_name", DataType::Utf8)]));
        Ok(flight_info_for(schema, arrow_flight::sql::CommandGetCatalogs {}.as_any().encode_to_vec(), request.into_inner()))
    }

    async fn do_get_catalogs(
        &self,
        _query: arrow_flight::sql::CommandGetCatalogs,
        _request: tonic::Request<arrow_flight::Ticket>,
    ) -> std::result::Result<tonic::Response<<Self as arrow_flight::flight_service_server::FlightService>::DoGetStream>, tonic::Status> {
        let schema = Arc::new(Schema::new(vec![field("catalog_name", DataType::Utf8)]));
        Ok(tonic::Response::new(flight_stream(vec![utf8_batch(&schema, vec![vec![NSDB_CATALOG.to_string()]])])))
    }

    async fn get_flight_info_schemas(
        &self,
        query: arrow_flight::sql::CommandGetDbSchemas,
        request: tonic::Request<arrow_flight::FlightDescriptor>,
    ) -> std::result::Result<tonic::Response<arrow_flight::FlightInfo>, tonic::Status> {
        use arrow_flight::sql::ProstMessageExt as _;
        use prost::Message as _;
        let schema = Arc::new(Schema::new(vec![field("catalog_name", DataType::Utf8), field("db_schema_name", DataType::Utf8)]));
        Ok(flight_info_for(schema, query.as_any().encode_to_vec(), request.into_inner()))
    }

    async fn do_get_schemas(
        &self,
        _query: arrow_flight::sql::CommandGetDbSchemas,
        _request: tonic::Request<arrow_flight::Ticket>,
    ) -> std::result::Result<tonic::Response<<Self as arrow_flight::flight_service_server::FlightService>::DoGetStream>, tonic::Status> {
        let schema = Arc::new(Schema::new(vec![field("catalog_name", DataType::Utf8), field("db_schema_name", DataType::Utf8)]));
        Ok(tonic::Response::new(flight_stream(vec![utf8_batch(&schema, vec![vec![NSDB_CATALOG.into(), NSDB_SCHEMA.into()]])])))
    }

    async fn get_flight_info_tables(
        &self,
        query: arrow_flight::sql::CommandGetTables,
        request: tonic::Request<arrow_flight::FlightDescriptor>,
    ) -> std::result::Result<tonic::Response<arrow_flight::FlightInfo>, tonic::Status> {
        use arrow_flight::sql::ProstMessageExt as _;
        use prost::Message as _;
        let schema = tables_schema();
        Ok(flight_info_for(schema, query.as_any().encode_to_vec(), request.into_inner()))
    }

    async fn do_get_tables(
        &self,
        _query: arrow_flight::sql::CommandGetTables,
        _request: tonic::Request<arrow_flight::Ticket>,
    ) -> std::result::Result<tonic::Response<<Self as arrow_flight::flight_service_server::FlightService>::DoGetStream>, tonic::Status> {
        let schema = tables_schema();
        let rows = NSDB_TABLES.iter().map(|t| vec![NSDB_CATALOG.into(), NSDB_SCHEMA.into(), t.to_string(), "TABLE".into(), String::new()]).collect();
        Ok(tonic::Response::new(flight_stream(vec![utf8_batch(&schema, rows)])))
    }

    async fn get_flight_info_table_types(
        &self,
        _query: arrow_flight::sql::CommandGetTableTypes,
        request: tonic::Request<arrow_flight::FlightDescriptor>,
    ) -> std::result::Result<tonic::Response<arrow_flight::FlightInfo>, tonic::Status> {
        use arrow_flight::sql::ProstMessageExt as _;
        use prost::Message as _;
        let schema = Arc::new(Schema::new(vec![field("table_type", DataType::Utf8)]));
        Ok(flight_info_for(schema, arrow_flight::sql::CommandGetTableTypes {}.as_any().encode_to_vec(), request.into_inner()))
    }

    async fn do_get_table_types(
        &self,
        _query: arrow_flight::sql::CommandGetTableTypes,
        _request: tonic::Request<arrow_flight::Ticket>,
    ) -> std::result::Result<tonic::Response<<Self as arrow_flight::flight_service_server::FlightService>::DoGetStream>, tonic::Status> {
        let schema = Arc::new(Schema::new(vec![field("table_type", DataType::Utf8)]));
        Ok(tonic::Response::new(flight_stream(vec![utf8_batch(&schema, vec![vec!["TABLE".into()]])])))
    }

    async fn get_flight_info_sql_info(
        &self,
        query: arrow_flight::sql::CommandGetSqlInfo,
        request: tonic::Request<arrow_flight::FlightDescriptor>,
    ) -> std::result::Result<tonic::Response<arrow_flight::FlightInfo>, tonic::Status> {
        use arrow_flight::sql::ProstMessageExt as _;
        use prost::Message as _;
        let schema = sql_info_schema();
        Ok(flight_info_for(schema, query.as_any().encode_to_vec(), request.into_inner()))
    }

    async fn do_get_sql_info(
        &self,
        _query: arrow_flight::sql::CommandGetSqlInfo,
        _request: tonic::Request<arrow_flight::Ticket>,
    ) -> std::result::Result<tonic::Response<<Self as arrow_flight::flight_service_server::FlightService>::DoGetStream>, tonic::Status> {
        let schema = sql_info_schema();
        // ODBC: 17 = SQL_DATABASE_NAME, 114 = SQL_CATALOG_NAME
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(datafusion::arrow::array::Int32Array::from(vec![17, 114])),
                Arc::new(StringArray::from(vec![NSDB_CATALOG, NSDB_CATALOG])),
            ],
        ).map_err(|e| tonic::Status::internal(e.to_string()))?;
        Ok(tonic::Response::new(flight_stream(vec![batch])))
    }

    async fn register_sql_info(
        &self,
        _id: i32,
        _result: &arrow_flight::sql::SqlInfo,
    ) {
    }
}

// ---------------- pgwire (protocolo PostgreSQL) ----------------

pub struct NsdbPgWire {
    db: PathBuf,
    query_parser: Arc<pgwire::api::stmt::NoopQueryParser>,
}

fn pg_type_of(dt: &DataType) -> pgwire::error::PgWireResult<pgwire::api::Type> {
    use pgwire::api::Type;
    Ok(match dt {
        DataType::Utf8 => Type::VARCHAR,
        DataType::Float64 => Type::FLOAT8,
        DataType::Float32 => Type::FLOAT4,
        DataType::Int64 | DataType::UInt64 => Type::INT8,
        DataType::Int32 | DataType::UInt32 => Type::INT4,
        DataType::Int16 | DataType::UInt16 => Type::INT2,
        DataType::Boolean => Type::BOOL,
        other => {
            return Err(pgwire::error::PgWireError::UserError(Box::new(
                pgwire::error::ErrorInfo::new("ERROR".to_owned(), "XX000".to_owned(), format!("tipo não suportado no pgwire: {other}")),
            )))
        }
    })
}

async fn encode_df_pg<'a>(df: datafusion::dataframe::DataFrame) -> pgwire::error::PgWireResult<pgwire::api::results::QueryResponse<'a>> {
    encode_df_pg_fmt(df, &pgwire::api::portal::Format::UnifiedText).await
}

async fn encode_df_pg_fmt<'a>(
    df: datafusion::dataframe::DataFrame,
    format: &pgwire::api::portal::Format,
) -> pgwire::error::PgWireResult<pgwire::api::results::QueryResponse<'a>> {
    use futures::StreamExt as _;
    use pgwire::api::results::{DataRowEncoder, FieldInfo, QueryResponse};
    let schema = df.schema();
    let fields = Arc::new(
        schema.fields().iter().enumerate()
            .map(|(i, f)| Ok(FieldInfo::new(f.name().into(), None, None, pg_type_of(f.data_type())?, format.format_for(i))))
            .collect::<pgwire::error::PgWireResult<Vec<FieldInfo>>>()?,
    );
    let stream = df.execute_stream().await
        .map_err(|e| pgwire::error::PgWireError::ApiError(Box::new(e)))?;
    let fields_ref = fields.clone();
    let pg_rows = stream.map(move |rb| {
        let rb = rb.expect("batch do DataFusion");
        let fields_ref = fields_ref.clone();
        let row_stream = (0..rb.num_rows()).map(move |row| {
            let mut encoder = DataRowEncoder::new(fields_ref.clone());
            for col in 0..rb.num_columns() {
                let arr = rb.column(col);
                if arr.is_null(row) {
                    encoder.encode_field(&None::<i32>).unwrap();
                    continue;
                }
                match arr.data_type() {
                    DataType::Utf8 => {
                        let a = arr.as_any().downcast_ref::<StringArray>().unwrap();
                        encoder.encode_field(&a.value(row)).unwrap();
                    }
                    DataType::Float64 => {
                        let a = arr.as_any().downcast_ref::<Float64Array>().unwrap();
                        encoder.encode_field(&a.value(row)).unwrap();
                    }
                    DataType::Int64 => {
                        let a = arr.as_any().downcast_ref::<Int64Array>().unwrap();
                        encoder.encode_field(&a.value(row)).unwrap();
                    }
                    DataType::UInt64 => {
                        let a = arr.as_any().downcast_ref::<UInt64Array>().unwrap();
                        encoder.encode_field(&(a.value(row) as i64)).unwrap();
                    }
                    DataType::Int32 => {
                        let a = arr.as_any().downcast_ref::<Int32Array>().unwrap();
                        encoder.encode_field(&a.value(row)).unwrap();
                    }
                    other => encoder.encode_field(&format!("{other:?}")).unwrap(),
                }
            }
            encoder.finish()
        });
        futures::stream::iter(row_stream)
    }).flatten();
    Ok(QueryResponse::new(fields, pg_rows))
}

#[async_trait::async_trait]
impl pgwire::api::query::SimpleQueryHandler for NsdbPgWire {
    async fn do_query<'a, C>(
        &self,
        _client: &mut C,
        query: &'a str,
    ) -> pgwire::error::PgWireResult<Vec<pgwire::api::results::Response<'a>>>
    where
        C: pgwire::api::ClientInfo + Unpin + Send + Sync,
    {
        use pgwire::api::results::{Response, Tag};
        let upper = query.trim_start().to_ascii_uppercase();
        if upper.starts_with("SELECT") || upper.starts_with("WITH") || upper.starts_with("VALUES") || upper.starts_with("SHOW") {
            if upper.starts_with("SHOW") {
                return Ok(vec![Response::Execution(Tag::new("OK").with_rows(0))]);
            }
            let (rewritten, (wd, ws)) = translate_signal_windows(query);
            let ctx = build_context_params(&self.db, wd, ws)
                .map_err(|e| pgwire::error::PgWireError::UserError(Box::new(pgwire::error::ErrorInfo::new("ERROR".to_owned(), "XX000".to_owned(), format!("{e:#}")))))?;
            let df = ctx.sql(&rewritten).await
                .map_err(|e| pgwire::error::PgWireError::ApiError(Box::new(e)))?;
            let resp = encode_df_pg(df).await?;
            Ok(vec![Response::Query(resp)])
        } else if ["BEGIN", "COMMIT", "ROLLBACK", "SET"].iter().any(|k| upper.starts_with(k)) {
            Ok(vec![Response::Execution(Tag::new("OK").with_rows(0))])
        } else {
            Ok(vec![Response::Error(Box::new(pgwire::error::ErrorInfo::new(
                "ERROR".to_owned(), "XX000".to_owned(),
                "pgwire do Neural-SGBD é somente-leitura (DataFusion): use SELECT/WITH".to_owned(),
            )))])
        }
    }
}

fn portal_scalar_params(portal: &pgwire::api::portal::Portal<String>) -> Vec<ScalarValue> {
    use pgwire::api::Type as PgType;
    let mut out = Vec::new();
    for i in 0..portal.parameter_len() {
        let ty = portal.statement.parameter_types.get(i);
        let scalar = if ty == Some(&PgType::INT8) {
            portal.parameter::<i64>(i, &PgType::INT8).map(|v| ScalarValue::Int64(v)).ok()
        } else if ty == Some(&PgType::INT4) {
            portal.parameter::<i32>(i, &PgType::INT4).map(|v| ScalarValue::Int32(v)).ok()
        } else if ty == Some(&PgType::INT2) {
            portal.parameter::<i16>(i, &PgType::INT2).map(|v| ScalarValue::Int16(v)).ok()
        } else if ty == Some(&PgType::FLOAT8) {
            portal.parameter::<f64>(i, &PgType::FLOAT8).map(|v| ScalarValue::Float64(v)).ok()
        } else if ty == Some(&PgType::BOOL) {
            portal.parameter::<bool>(i, &PgType::BOOL).map(|v| ScalarValue::Boolean(v)).ok()
        } else {
            portal.parameters.get(i).and_then(|b| b.as_ref())
                .map(|b| ScalarValue::Utf8(Some(String::from_utf8_lossy(b).into_owned())))
        };
        out.push(scalar.unwrap_or(ScalarValue::Null));
    }
    out
}

#[async_trait::async_trait]
impl pgwire::api::query::ExtendedQueryHandler for NsdbPgWire {
    type Statement = String;
    type QueryParser = pgwire::api::stmt::NoopQueryParser;

    fn query_parser(&self) -> Arc<Self::QueryParser> {
        self.query_parser.clone()
    }

    async fn do_query<'a, C>(
        &self,
        _client: &mut C,
        portal: &'a pgwire::api::portal::Portal<Self::Statement>,
        _max_rows: usize,
    ) -> pgwire::error::PgWireResult<pgwire::api::results::Response<'a>>
    where
        C: pgwire::api::ClientInfo + Unpin + Send + Sync,
    {
        use pgwire::api::results::{Response, Tag};
        let query = portal.statement.statement.as_str();
        let upper = query.trim_start().to_ascii_uppercase();
        if upper.starts_with("SELECT") || upper.starts_with("WITH") || upper.starts_with("VALUES") {
            let (rewritten, (wd, ws)) = translate_signal_windows(query);
            let ctx = build_context_params(&self.db, wd, ws)
                .map_err(|e| pgwire::error::PgWireError::UserError(Box::new(pgwire::error::ErrorInfo::new("ERROR".to_owned(), "XX000".to_owned(), format!("{e:#}")))))?;
            let df = ctx.sql(&rewritten).await
                .map_err(|e| pgwire::error::PgWireError::ApiError(Box::new(e)))?;
            let df = df.with_param_values(portal_scalar_params(portal))
                .map_err(|e| pgwire::error::PgWireError::ApiError(Box::new(e)))?;
            let resp = encode_df_pg_fmt(df, &portal.result_column_format).await?;
            Ok(Response::Query(resp))
        } else {
            Ok(Response::Execution(Tag::new("OK").with_rows(0)))
        }
    }

    async fn do_describe<C>(
        &self,
        _client: &mut C,
        target: pgwire::api::query::StatementOrPortal<'_, Self::Statement>,
    ) -> pgwire::error::PgWireResult<pgwire::api::results::DescribeResponse>
    where
        C: pgwire::api::ClientInfo + Unpin + Send + Sync,
    {
        use pgwire::api::portal::Format;
        use pgwire::api::results::{DescribeResponse, FieldInfo};
        let (query, param_types, fmt) = match &target {
            pgwire::api::query::StatementOrPortal::Statement(stmt) => (
                stmt.statement.as_str(),
                Some(stmt.parameter_types.clone()),
                Format::UnifiedText,
            ),
            pgwire::api::query::StatementOrPortal::Portal(portal) => (
                portal.statement.statement.as_str(),
                None,
                portal.result_column_format.clone(),
            ),
        };
        let upper = query.trim_start().to_ascii_uppercase();
        if !(upper.starts_with("SELECT") || upper.starts_with("WITH")) {
            return Ok(DescribeResponse::new(param_types, Vec::new()));
        }
        let (rewritten, (wd, ws)) = translate_signal_windows(query);
        let ctx = build_context_params(&self.db, wd, ws)
            .map_err(|e| pgwire::error::PgWireError::UserError(Box::new(pgwire::error::ErrorInfo::new("ERROR".to_owned(), "XX000".to_owned(), format!("{e:#}")))))?;
        let df = ctx.sql(&rewritten).await
            .map_err(|e| pgwire::error::PgWireError::ApiError(Box::new(e)))?;
        let fields = df.schema().fields().iter().enumerate()
            .map(|(i, f)| Ok(FieldInfo::new(f.name().into(), None, None, pg_type_of(f.data_type())?, fmt.format_for(i))))
            .collect::<pgwire::error::PgWireResult<Vec<FieldInfo>>>()?;
        Ok(DescribeResponse::new(param_types, fields))
    }
}

/// Sobe o servidor pgwire (trust local, somente-leitura, simple query).
pub async fn serve_pgwire(db: &PathBuf, addr: &str) -> Result<()> {
    use pgwire::api::auth::noop::NoopStartupHandler;
    use pgwire::api::{MakeHandler, StatelessMakeHandler};
    use pgwire::tokio::process_socket;
    let handler = Arc::new(NsdbPgWire {
        db: db.clone(),
        query_parser: Arc::new(pgwire::api::stmt::NoopQueryParser::new()),
    });
    let processor = Arc::new(StatelessMakeHandler::new(handler.clone()));
    let placeholder = Arc::new(StatelessMakeHandler::new(handler));
    let authenticator = Arc::new(StatelessMakeHandler::new(Arc::new(NoopStartupHandler)));
    let listener = tokio::net::TcpListener::bind(addr).await
        .with_context(|| format!("bind pgwire {addr}"))?;
    println!("Neural-SGBD pgwire → postgresql://{addr} (db: {}, somente-leitura)", db.display());
    loop {
        let (socket, _) = listener.accept().await?;
        let authenticator_ref = authenticator.make();
        let processor_ref = processor.make();
        let placeholder_ref = placeholder.make();
        tokio::spawn(async move {
            let _ = process_socket(socket, None, authenticator_ref, processor_ref, placeholder_ref).await;
        });
    }
}

/// Sobe o servidor Arrow Flight SQL (bloqueante até encerrar o processo).
pub async fn serve_flight(db: &PathBuf, addr: &str) -> Result<()> {
    let service = NsdbFlightSql::new(db)?;
    let server = arrow_flight::flight_service_server::FlightServiceServer::new(service);
    let addr: std::net::SocketAddr = addr.parse().context("endereço Flight inválido")?;
    println!("Neural-SGBD Flight SQL → grpc://{addr} (db: {})", db.display());
    tonic::transport::Server::builder()
        .add_service(server)
        .serve(addr)
        .await
        .context("servidor Flight")?;
    Ok(())
}

/// Formatador texto mínimo (estilo psql) para os tipos usados nos schemas.
fn batches_to_string(batches: &[RecordBatch]) -> String {
    use datafusion::arrow::array::*;
    let mut out = String::new();
    for batch in batches {
        let cols: Vec<String> = batch.schema().fields().iter().map(|f| f.name().clone()).collect();
        out.push_str(&cols.join(" | "));
        out.push('\n');
        out.push_str(&cols.iter().map(|c| "-".repeat(c.len())).collect::<Vec<_>>().join("-+-"));
        out.push('\n');
        for row in 0..batch.num_rows() {
            let mut cells = Vec::new();
            for (ci, col) in batch.columns().iter().enumerate() {
                let cell = match col.data_type() {
                    DataType::Utf8 => col.as_any().downcast_ref::<StringArray>().map(|a| if a.is_null(row) { "NULL".to_string() } else { a.value(row).to_string() }).unwrap_or_default(),
                    DataType::Float64 => col.as_any().downcast_ref::<Float64Array>().map(|a| format!("{:.6}", a.value(row))).unwrap_or_default(),
                    DataType::Int64 => col.as_any().downcast_ref::<Int64Array>().map(|a| a.value(row).to_string()).unwrap_or_default(),
                    DataType::Int32 => col.as_any().downcast_ref::<Int32Array>().map(|a| a.value(row).to_string()).unwrap_or_default(),
                    DataType::UInt64 => col.as_any().downcast_ref::<UInt64Array>().map(|a| a.value(row).to_string()).unwrap_or_default(),
                    dt => format!("{:?}", dt),
                };
                let _ = ci;
                cells.push(cell);
            }
            out.push_str(&cells.join(" | "));
            out.push('\n');
        }
    }
    if out.is_empty() {
        out.push_str("(0 linhas)\n");
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use neuralsgbd_catalog::SessionRow;
    use neuralsgbd_core::{ClockSync, SignalChunk};

    #[tokio::test]
    async fn pushdown_streaming_filtra_sessao_canal_e_janelas() {
        let dir = std::env::temp_dir().join(format!("nsdb_df_wave2_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(dir.join("segments")).unwrap();
        let cat = Catalog::open(&dir).unwrap();
        cat.upsert_subject("S1", "S1", "T").unwrap();
        cat.upsert_rig("R1", "R1", "{}").unwrap();
        for (sid, amp) in [("sess-a", 4000.0), ("sess-b", 9000.0)] {
            cat.create_session(
                &SessionRow {
                    session_id: sid.into(),
                    subject_id: "S1".into(),
                    rig_id: "R1".into(),
                    protocol: "T".into(),
                    started_at: String::new(),
                    sample_rate_hz: 250.0,
                },
                "{}",
            )
            .unwrap();
            let mut data = Vec::new();
            for c in 0..2 {
                data.extend(neuralsgbd_dsp::synthetic_channel(250, 250.0, c, amp, 7));
            }
            let chunk = SignalChunk {
                session_id: sid.into(),
                channel_names: vec!["Cz".into(), "Pz".into()],
                missing_channels: Vec::new(),
                channel_scales: Vec::new(),
                channel_offsets: Vec::new(),
                shard_index: 0,
                shard_count: 1,
                sample_rate_hz: 250.0,
                start_device_ts_ns: 0,
                start_ingest_ts_ns: 0,
                end_device_ts_ns: 1_000_000_000,
                data,
            };
            let fname = format!("{sid}_000000_0.nsg");
            let info = neuralsgbd_storage::write_segment(
                dir.join("segments").join(&fname),
                0,
                &chunk,
                ClockSync::new(0, 0),
            )
            .unwrap();
            cat.record_segment(
                &format!("seg-{sid}-0"),
                sid,
                &format!("segments/{fname}"),
                0,
                0,
                1_000_000_000,
                2,
                250,
                info.bytes_raw,
                info.bytes_compressed,
                "{}",
            )
            .unwrap();
        }

        let res = run_sql(
            &dir,
            "SELECT session_id, channel_name, COUNT(*) AS n FROM signal WHERE session_id = 'sess-a' AND channel_name = 'Cz' GROUP BY session_id, channel_name",
        )
        .await
        .unwrap();
        assert!(res.contains("sess-a | Cz | 250"), "resultado inesperado:\n{res}");
        assert!(!res.contains("sess-b"));
        assert!(!res.contains("Pz"));

        let win = run_sql(
            &dir,
            "SELECT session_id, channels_used FROM signal_windows WHERE session_id = 'sess-b'",
        )
        .await
        .unwrap();
        assert!(win.contains("sess-b | 2"), "janelas inesperadas:\n{win}");
        assert!(!win.contains("sess-a"));

        let _ = std::fs::remove_dir_all(&dir);
    }
}
