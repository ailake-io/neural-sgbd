//! Backup & Exportação Lakehouse: **Apache Parquet (ZSTD)** e **Apache Iceberg v2** (v1.0.0).
//!
//! - **Parquet:** arquivos `.parquet` tipados com compressão ZSTD e `PARQUET:field_id`
//!   em cada coluna (lidos diretamente por DuckDB, PyArrow, Polars, Spark e BigQuery).
//! - **Apache Iceberg v2:** gera um warehouse Iceberg v2 conforme a especificação
//!   oficial para cada tabela:
//!   - `data/00000-0-<uuid>.parquet` (Parquet ZSTD com `PARQUET:field_id`)
//!   - `metadata/<uuid>-m0.avro` (Manifest File Avro OCF v1.11)
//!   - `metadata/snap-<id>-1-<uuid>.avro` (Manifest List Avro OCF v1.11)
//!   - `metadata/v<N>.metadata.json` (Table Metadata v2 com snapshots + snapshot-log)
//!   - `metadata/version-hint.text` (incrementa `v1 → v2 → ...` preservando histórico Time Travel!)

use arrow_array::{
    builder::{BooleanBuilder, Float64Builder, Int64Builder, StringBuilder},
    ArrayRef, RecordBatch,
};
use arrow_schema::{DataType, Field, Schema};
use parquet::{
    arrow::ArrowWriter,
    basic::{Compression, ZstdLevel},
    file::properties::WriterProperties,
};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fs::File;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

/// Coluna tipada para exportação Parquet / Iceberg.
#[derive(Debug, Clone)]
pub enum TableColumn {
    Int64 { name: String, values: Vec<Option<i64>> },
    Float64 { name: String, values: Vec<Option<f64>> },
    Utf8 { name: String, values: Vec<Option<String>> },
    Boolean { name: String, values: Vec<Option<bool>> },
}

impl TableColumn {
    pub fn name(&self) -> &str {
        match self {
            TableColumn::Int64 { name, .. }
            | TableColumn::Float64 { name, .. }
            | TableColumn::Utf8 { name, .. }
            | TableColumn::Boolean { name, .. } => name,
        }
    }

    pub fn len(&self) -> usize {
        match self {
            TableColumn::Int64 { values, .. } => values.len(),
            TableColumn::Float64 { values, .. } => values.len(),
            TableColumn::Utf8 { values, .. } => values.len(),
            TableColumn::Boolean { values, .. } => values.len(),
        }
    }

    fn iceberg_type(&self) -> &'static str {
        match self {
            TableColumn::Int64 { .. } => "long",
            TableColumn::Float64 { .. } => "double",
            TableColumn::Utf8 { .. } => "string",
            TableColumn::Boolean { .. } => "boolean",
        }
    }

    fn to_arrow(&self, field_id: usize) -> (Field, ArrayRef) {
        let mut meta = HashMap::new();
        meta.insert("PARQUET:field_id".to_string(), field_id.to_string());
        match self {
            TableColumn::Int64 { name, values } => {
                let mut b = Int64Builder::with_capacity(values.len());
                for &v in values { b.append_option(v); }
                (Field::new(name, DataType::Int64, true).with_metadata(meta), Arc::new(b.finish()))
            }
            TableColumn::Float64 { name, values } => {
                let mut b = Float64Builder::with_capacity(values.len());
                for &v in values { b.append_option(v); }
                (Field::new(name, DataType::Float64, true).with_metadata(meta), Arc::new(b.finish()))
            }
            TableColumn::Utf8 { name, values } => {
                let mut b = StringBuilder::with_capacity(values.len(), values.len() * 16);
                for v in values { b.append_option(v.as_deref()); }
                (Field::new(name, DataType::Utf8, true).with_metadata(meta), Arc::new(b.finish()))
            }
            TableColumn::Boolean { name, values } => {
                let mut b = BooleanBuilder::with_capacity(values.len());
                for &v in values { b.append_option(v); }
                (Field::new(name, DataType::Boolean, true).with_metadata(meta), Arc::new(b.finish()))
            }
        }
    }
}

#[derive(Debug, Clone)]
pub struct TableData {
    pub name: String,
    pub columns: Vec<TableColumn>,
}

impl TableData {
    pub fn row_count(&self) -> usize {
        self.columns.first().map(|c| c.len()).unwrap_or(0)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LakehouseTableReport {
    pub table: String,
    pub rows: usize,
    pub data_file: String,
    pub bytes: u64,
    pub metadata_file: Option<String>,
    pub snapshot_id: Option<i64>,
    pub iceberg_version: Option<u32>,
}

fn io_err(msg: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::Other, msg.into())
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

fn pseudo_uuid(seed_str: &str) -> String {
    use std::sync::atomic::{AtomicU64, Ordering};
    static CTR: AtomicU64 = AtomicU64::new(1);
    let c = CTR.fetch_add(1, Ordering::Relaxed);
    let t = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let mut h1 = crc32fast::Hasher::new();
    h1.update(seed_str.as_bytes());
    h1.update(&t.to_le_bytes());
    h1.update(&c.to_le_bytes());
    let a = h1.finalize();
    let mut h2 = crc32fast::Hasher::new();
    h2.update(&a.to_le_bytes());
    h2.update(&std::process::id().to_le_bytes());
    h2.update(seed_str.as_bytes());
    let b = h2.finalize();
    let p1 = a;
    let p2 = (b >> 16) as u16;
    let p3 = ((b & 0x0FFF) as u16) | 0x4000; // UUID v4 marker
    let p4 = (((t as u16) & 0x3FFF) | 0x8000);
    let p5 = ((t >> 16) ^ ((c as u128) << 12)) & 0xFFFF_FFFF_FFFF;
    format!("{p1:08x}-{p2:04x}-{p3:04x}-{p4:04x}-{p5:012x}")
}

/// Escreve uma tabela tipada em formato **Apache Parquet (ZSTD)** com `PARQUET:field_id`.
pub fn write_parquet_table(table: &TableData, out_path: impl AsRef<Path>) -> io::Result<u64> {
    let out_path = out_path.as_ref();
    if let Some(parent) = out_path.parent() {
        if !parent.as_os_str().is_empty() {
            std::fs::create_dir_all(parent)?;
        }
    }
    let mut fields = Vec::with_capacity(table.columns.len());
    let mut arrays = Vec::with_capacity(table.columns.len());
    for (idx, col) in table.columns.iter().enumerate() {
        let (f, arr) = col.to_arrow(idx + 1);
        fields.push(f);
        arrays.push(arr);
    }
    let schema = Arc::new(Schema::new(fields));
    let batch = RecordBatch::try_new(schema.clone(), arrays)
        .map_err(|e| io_err(format!("RecordBatch {}: {e}", table.name)))?;
    let props = WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::try_new(3).map_err(|e| io_err(e.to_string()))?))
        .build();
    let file = File::create(out_path)?;
    let mut writer = ArrowWriter::try_new(file, schema, Some(props))
        .map_err(|e| io_err(format!("ArrowWriter {}: {e}", table.name)))?;
    writer
        .write(&batch)
        .map_err(|e| io_err(format!("Parquet write {}: {e}", table.name)))?;
    writer
        .close()
        .map_err(|e| io_err(format!("Parquet close {}: {e}", table.name)))?;
    Ok(std::fs::metadata(out_path)?.len())
}

// ---------------- Escritor Avro OCF minimalista (spec Avro 1.11 / Iceberg v2) ----------------

fn avro_write_long(buf: &mut Vec<u8>, v: i64) {
    let mut n = ((v << 1) ^ (v >> 63)) as u64;
    while (n & !0x7F) != 0 {
        buf.push(((n as u8) & 0x7F) | 0x80);
        n >>= 7;
    }
    buf.push(n as u8);
}

fn avro_write_int(buf: &mut Vec<u8>, v: i32) {
    avro_write_long(buf, v as i64);
}

fn avro_write_bytes(buf: &mut Vec<u8>, b: &[u8]) {
    avro_write_long(buf, b.len() as i64);
    buf.extend_from_slice(b);
}

fn avro_write_str(buf: &mut Vec<u8>, s: &str) {
    avro_write_bytes(buf, s.as_bytes());
}

fn avro_write_opt_long(buf: &mut Vec<u8>, v: Option<i64>) {
    match v {
        None => avro_write_int(buf, 0),
        Some(x) => {
            avro_write_int(buf, 1);
            avro_write_long(buf, x);
        }
    }
}

fn avro_write_empty_array(buf: &mut Vec<u8>) {
    avro_write_long(buf, 0);
}

/// Escreve um Avro Object Container File (`.avro`, codec `null`) com 1 bloco de registros.
fn write_avro_ocf(
    path: &Path,
    schema_json: &str,
    meta_extra: &[(&str, &str)],
    record_count: usize,
    records_bytes: &[u8],
) -> io::Result<u64> {
    use std::io::Write;
    let mut out = Vec::with_capacity(schema_json.len() + records_bytes.len() + 256);
    // Magic "Obj\x01"
    out.extend_from_slice(b"Obj\x01");
    // Header metadata map: avro.schema, avro.codec, + extras Iceberg
    let n_meta = 2 + meta_extra.len();
    avro_write_long(&mut out, n_meta as i64);
    avro_write_str(&mut out, "avro.schema");
    avro_write_bytes(&mut out, schema_json.as_bytes());
    avro_write_str(&mut out, "avro.codec");
    avro_write_bytes(&mut out, b"null");
    for &(k, v) in meta_extra {
        avro_write_str(&mut out, k);
        avro_write_bytes(&mut out, v.as_bytes());
    }
    avro_write_long(&mut out, 0); // fim do map

    // Sync marker (16 bytes determinísticos)
    let sync: [u8; 16] = *b"NSDB_ICEBERG_V2!";
    out.extend_from_slice(&sync);

    if record_count > 0 {
        avro_write_long(&mut out, record_count as i64);
        avro_write_long(&mut out, records_bytes.len() as i64);
        out.extend_from_slice(records_bytes);
        out.extend_from_slice(&sync);
    }

    let mut f = File::create(path)?;
    f.write_all(&out)?;
    f.sync_all()?;
    Ok(out.len() as u64)
}

fn iceberg_schema_json(table: &TableData) -> serde_json::Value {
    let fields: Vec<serde_json::Value> = table
        .columns
        .iter()
        .enumerate()
        .map(|(i, c)| {
            serde_json::json!({
                "id": i + 1,
                "name": c.name(),
                "required": false,
                "type": c.iceberg_type(),
            })
        })
        .collect();
    serde_json::json!({
        "type": "struct",
        "schema-id": 0,
        "fields": fields,
    })
}

/// Escreve (ou cria novo snapshot incremental `v1 → v2 → ...`) de uma tabela em
/// formato **Apache Iceberg v2** completo em `<warehouse_dir>/<table_name>/`.
/// Compatível com DuckDB (`iceberg_scan`), PyIceberg, Apache Spark, Trino e BigLake.
pub fn write_iceberg_table(
    table: &TableData,
    warehouse_dir: impl AsRef<Path>,
) -> io::Result<LakehouseTableReport> {
    let table_dir = warehouse_dir.as_ref().join(&table.name);
    let data_dir = table_dir.join("data");
    let meta_dir = table_dir.join("metadata");
    std::fs::create_dir_all(&data_dir)?;
    std::fs::create_dir_all(&meta_dir)?;

    let abs_table_dir = std::fs::canonicalize(&table_dir).unwrap_or_else(|_| table_dir.clone());
    let location = abs_table_dir.to_string_lossy().replace('\\', "/");

    // Detecta versão anterior (Time Travel incremental se já existir backup Iceberg!)
    let hint_path = meta_dir.join("version-hint.text");
    let (prev_ver, mut prev_meta): (u32, Option<serde_json::Value>) = if hint_path.exists() {
        let v: u32 = std::fs::read_to_string(&hint_path)
            .ok()
            .and_then(|s| s.trim().parse().ok())
            .unwrap_or(0);
        let prev_file = meta_dir.join(format!("v{v}.metadata.json"));
        let val = std::fs::read_to_string(&prev_file)
            .ok()
            .and_then(|s| serde_json::from_str(&s).ok());
        (v, val)
    } else {
        (0, None)
    };

    let next_ver = prev_ver + 1;
    let seq_num = prev_meta
        .as_ref()
        .and_then(|m| m["last-sequence-number"].as_i64())
        .unwrap_or(0)
        + 1;
    let parent_snapshot_id = prev_meta
        .as_ref()
        .and_then(|m| m["current-snapshot-id"].as_i64());
    let table_uuid = prev_meta
        .as_ref()
        .and_then(|m| m["table-uuid"].as_str())
        .map(String::from)
        .unwrap_or_else(|| pseudo_uuid(&format!("tbl-{}", table.name)));

    let ts_ms = now_ms();
    let snapshot_id = ts_ms * 1000 + (seq_num & 0x3FF);
    let file_uuid = pseudo_uuid(&format!("data-{}-{seq_num}", table.name));
    let manifest_uuid = pseudo_uuid(&format!("mf-{}-{seq_num}", table.name));
    let mlist_uuid = pseudo_uuid(&format!("ml-{}-{seq_num}", table.name));

    // 1) Grava Parquet com PARQUET:field_id
    let data_file_name = format!("00000-0-{file_uuid}.parquet");
    let data_file_path = data_dir.join(&data_file_name);
    let data_bytes = write_parquet_table(table, &data_file_path)?;
    let abs_data_path = format!("{location}/data/{data_file_name}");
    let row_count = table.row_count() as i64;

    // 2) Grava Manifest File Avro OCF (spec Iceberg v2 §Manifests)
    let manifest_schema = serde_json::json!({
        "type": "record",
        "name": "manifest_entry",
        "fields": [
            {"name": "status", "type": "int", "field-id": 0},
            {"name": "snapshot_id", "type": ["null", "long"], "default": null, "field-id": 1},
            {"name": "sequence_number", "type": ["null", "long"], "default": null, "field-id": 3},
            {"name": "file_sequence_number", "type": ["null", "long"], "default": null, "field-id": 4},
            {
                "name": "data_file",
                "field-id": 2,
                "type": {
                    "type": "record",
                    "name": "r2",
                    "fields": [
                        {"name": "content", "type": "int", "field-id": 134},
                        {"name": "file_path", "type": "string", "field-id": 100},
                        {"name": "file_format", "type": "string", "field-id": 101},
                        {"name": "partition", "type": {"type": "record", "name": "r102", "fields": []}, "field-id": 102},
                        {"name": "record_count", "type": "long", "field-id": 103},
                        {"name": "file_size_in_bytes", "type": "long", "field-id": 104}
                    ]
                }
            }
        ]
    });
    let mut mf_rec = Vec::new();
    avro_write_int(&mut mf_rec, 1); // status = 1 (ADDED)
    avro_write_opt_long(&mut mf_rec, Some(snapshot_id));
    avro_write_opt_long(&mut mf_rec, Some(seq_num));
    avro_write_opt_long(&mut mf_rec, Some(seq_num));
    // data_file record
    avro_write_int(&mut mf_rec, 0); // content = 0 (DATA)
    avro_write_str(&mut mf_rec, &abs_data_path);
    avro_write_str(&mut mf_rec, "PARQUET");
    // partition (empty struct -> 0 bytes)
    avro_write_long(&mut mf_rec, row_count);
    avro_write_long(&mut mf_rec, data_bytes as i64);

    let schema_val = iceberg_schema_json(table);
    let schema_str = serde_json::to_string(&schema_val).unwrap();
    let manifest_name = format!("{manifest_uuid}-m0.avro");
    let manifest_path_disk = meta_dir.join(&manifest_name);
    let abs_manifest_path = format!("{location}/metadata/{manifest_name}");
    let manifest_len = write_avro_ocf(
        &manifest_path_disk,
        &serde_json::to_string(&manifest_schema).unwrap(),
        &[
            ("schema", &schema_str),
            ("schema-id", "0"),
            ("partition-spec", "[]"),
            ("partition-spec-id", "0"),
            ("format-version", "2"),
            ("content", "data"),
        ],
        1,
        &mf_rec,
    )?;

    // 3) Grava Manifest List Avro OCF (spec Iceberg v2 §Manifest Lists)
    let mlist_schema = serde_json::json!({
        "type": "record",
        "name": "manifest_file",
        "fields": [
            {"name": "manifest_path", "type": "string", "field-id": 500},
            {"name": "manifest_length", "type": "long", "field-id": 501},
            {"name": "partition_spec_id", "type": "int", "field-id": 502},
            {"name": "content", "type": "int", "field-id": 517},
            {"name": "sequence_number", "type": "long", "field-id": 515},
            {"name": "min_sequence_number", "type": "long", "field-id": 516},
            {"name": "added_snapshot_id", "type": "long", "field-id": 503},
            {"name": "added_files_count", "type": "int", "field-id": 504},
            {"name": "existing_files_count", "type": "int", "field-id": 505},
            {"name": "deleted_files_count", "type": "int", "field-id": 506},
            {"name": "added_rows_count", "type": "long", "field-id": 512},
            {"name": "existing_rows_count", "type": "long", "field-id": 513},
            {"name": "deleted_rows_count", "type": "long", "field-id": 514},
            {"name": "partitions", "type": ["null", {"type": "array", "items": {
                "type": "record", "name": "r508", "fields": [
                    {"name": "contains_null", "type": "boolean", "field-id": 509},
                    {"name": "contains_nan", "type": ["null", "boolean"], "default": null, "field-id": 518},
                    {"name": "lower_bound", "type": ["null", "bytes"], "default": null, "field-id": 510},
                    {"name": "upper_bound", "type": ["null", "bytes"], "default": null, "field-id": 511}
                ]
            }}], "default": null, "field-id": 507}
        ]
    });
    let mut ml_rec = Vec::new();
    avro_write_str(&mut ml_rec, &abs_manifest_path);
    avro_write_long(&mut ml_rec, manifest_len as i64);
    avro_write_int(&mut ml_rec, 0); // partition_spec_id
    avro_write_int(&mut ml_rec, 0); // content = 0 (DATA)
    avro_write_long(&mut ml_rec, seq_num);
    avro_write_long(&mut ml_rec, seq_num);
    avro_write_long(&mut ml_rec, snapshot_id);
    avro_write_int(&mut ml_rec, 1); // added_files_count
    avro_write_int(&mut ml_rec, 0); // existing_files_count
    avro_write_int(&mut ml_rec, 0); // deleted_files_count
    avro_write_long(&mut ml_rec, row_count); // added_rows_count
    avro_write_long(&mut ml_rec, 0);
    avro_write_long(&mut ml_rec, 0);
    // partitions = Some([])
    avro_write_int(&mut ml_rec, 1);
    avro_write_empty_array(&mut ml_rec);

    let mlist_name = format!("snap-{snapshot_id}-1-{mlist_uuid}.avro");
    let mlist_path_disk = meta_dir.join(&mlist_name);
    let abs_mlist_path = format!("{location}/metadata/{mlist_name}");
    let seq_s = seq_num.to_string();
    let snap_s = snapshot_id.to_string();
    let mut ml_extra: Vec<(&str, &str)> = vec![
        ("snapshot-id", &snap_s),
        ("sequence-number", &seq_s),
        ("format-version", "2"),
    ];
    let parent_s;
    if let Some(pid) = parent_snapshot_id {
        parent_s = pid.to_string();
        ml_extra.push(("parent-snapshot-id", &parent_s));
    }
    write_avro_ocf(
        &mlist_path_disk,
        &serde_json::to_string(&mlist_schema).unwrap(),
        &ml_extra,
        1,
        &ml_rec,
    )?;

    // 4) Grava metadata/v<N>.metadata.json preservando histórico anterior
    let mut snapshots: Vec<serde_json::Value> = prev_meta
        .as_mut()
        .and_then(|m| m["snapshots"].as_array().cloned())
        .unwrap_or_default();
    let mut snapshot_log: Vec<serde_json::Value> = prev_meta
        .as_mut()
        .and_then(|m| m["snapshot-log"].as_array().cloned())
        .unwrap_or_default();
    let mut metadata_log: Vec<serde_json::Value> = prev_meta
        .as_mut()
        .and_then(|m| m["metadata-log"].as_array().cloned())
        .unwrap_or_default();

    if prev_ver > 0 {
        let prev_ts = prev_meta
            .as_ref()
            .and_then(|m| m["last-updated-ms"].as_i64())
            .unwrap_or(ts_ms);
        metadata_log.push(serde_json::json!({
            "timestamp-ms": prev_ts,
            "metadata-file": format!("{location}/metadata/v{prev_ver}.metadata.json"),
        }));
    }

    let mut snap_obj = serde_json::json!({
        "sequence-number": seq_num,
        "snapshot-id": snapshot_id,
        "timestamp-ms": ts_ms,
        "summary": {
            "operation": if prev_ver == 0 { "append" } else { "overwrite" },
            "added-data-files": "1",
            "added-records": row_count.to_string(),
            "added-files-size": data_bytes.to_string(),
            "total-records": row_count.to_string(),
            "total-data-files": "1",
            "total-files-size": data_bytes.to_string(),
            "engine": "Neural-SGBD",
        },
        "manifest-list": abs_mlist_path,
        "schema-id": 0,
    });
    if let Some(pid) = parent_snapshot_id {
        snap_obj["parent-snapshot-id"] = serde_json::json!(pid);
    }
    snapshots.push(snap_obj);
    snapshot_log.push(serde_json::json!({
        "timestamp-ms": ts_ms,
        "snapshot-id": snapshot_id,
    }));

    let metadata_json = serde_json::json!({
        "format-version": 2,
        "table-uuid": table_uuid,
        "location": location,
        "last-sequence-number": seq_num,
        "last-updated-ms": ts_ms,
        "last-column-id": table.columns.len(),
        "current-schema-id": 0,
        "schemas": [schema_val],
        "default-spec-id": 0,
        "partition-specs": [{"spec-id": 0, "fields": []}],
        "last-partition-id": 999,
        "default-sort-order-id": 0,
        "sort-orders": [{"order-id": 0, "fields": []}],
        "properties": {
            "write.format.default": "parquet",
            "write.parquet.compression-codec": "zstd",
            "created-by": concat!("Neural-SGBD ", env!("CARGO_PKG_VERSION")),
        },
        "current-snapshot-id": snapshot_id,
        "refs": {
            "main": {
                "snapshot-id": snapshot_id,
                "type": "branch",
            }
        },
        "snapshots": snapshots,
        "snapshot-log": snapshot_log,
        "metadata-log": metadata_log,
    });

    let meta_file = meta_dir.join(format!("v{next_ver}.metadata.json"));
    std::fs::write(&meta_file, serde_json::to_string_pretty(&metadata_json).unwrap())?;
    std::fs::write(&hint_path, next_ver.to_string())?;

    Ok(LakehouseTableReport {
        table: table.name.clone(),
        rows: table.row_count(),
        data_file: data_file_path.display().to_string(),
        bytes: data_bytes,
        metadata_file: Some(meta_file.display().to_string()),
        snapshot_id: Some(snapshot_id),
        iceberg_version: Some(next_ver),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parquet_e_iceberg_v2_snapshots_roundtrip() {
        let dir = std::env::temp_dir().join(format!("nsdb_lakehouse_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let tbl = TableData {
            name: "sessions".into(),
            columns: vec![
                TableColumn::Utf8 { name: "session_id".into(), values: vec![Some("s1".into()), Some("s2".into())] },
                TableColumn::Float64 { name: "sample_rate_hz".into(), values: vec![Some(1000.0), Some(20000.0)] },
                TableColumn::Int64 { name: "n_channels".into(), values: vec![Some(64), Some(1024)] },
                TableColumn::Boolean { name: "active".into(), values: vec![Some(true), Some(false)] },
            ],
        };
        let pq_path = dir.join("parquet").join("sessions.parquet");
        let pq_bytes = write_parquet_table(&tbl, &pq_path).unwrap();
        assert!(pq_bytes > 0);
        // Magic PAR1 no início e fim do arquivo Parquet
        let raw = std::fs::read(&pq_path).unwrap();
        assert_eq!(&raw[..4], b"PAR1");
        assert_eq!(&raw[raw.len() - 4..], b"PAR1");

        // Iceberg v2: v1 + v2 incremental (Time Travel!)
        let wh = dir.join("iceberg");
        let r1 = write_iceberg_table(&tbl, &wh).unwrap();
        assert_eq!(r1.iceberg_version, Some(1));
        assert_eq!(r1.rows, 2);
        let r2 = write_iceberg_table(&tbl, &wh).unwrap();
        assert_eq!(r2.iceberg_version, Some(2));
        let v2_json: serde_json::Value = serde_json::from_str(
            &std::fs::read_to_string(wh.join("sessions/metadata/v2.metadata.json")).unwrap()
        ).unwrap();
        assert_eq!(v2_json["format-version"], 2);
        assert_eq!(v2_json["snapshots"].as_array().unwrap().len(), 2);
        assert_eq!(std::fs::read_to_string(wh.join("sessions/metadata/version-hint.text")).unwrap(), "2");

        let _ = std::fs::remove_dir_all(&dir);
    }
}
