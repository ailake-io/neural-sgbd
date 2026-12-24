//! Bindings Python do Neural-SGBD (PyO3) — API embutida tipo DuckDB com
//! retorno nativo em dicts/lists Python e NumPy `ndarray` (sem precisar de `json.loads`).
//!
//! ```python
//! import neuralsgbd, numpy as np
//! with neuralsgbd.open("demo.nsdb") as db:
//!     db.ingest_array("s1", np.random.randn(8, 1000).astype(np.float32) * 50, 250.0)
//!     sig = db.read_signal("s1")              # sig["data"] é np.ndarray (8, 1000) float32
//!     win = db.query_windows("s1", car=True)  # dict Python nativo
//! ```

use nsdb::Database;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyDict, PyList};

type PyResult<T> = Result<T, PyErr>;

fn err(e: impl std::fmt::Display) -> PyErr {
    PyValueError::new_err(format!("{e:#}"))
}

/// Converte qualquer `serde_json::Value` para objetos Python nativos
/// (`dict`, `list`, `int`, `float`, `bool`, `str`, `None`).
fn value_to_py(py: Python<'_>, v: &serde_json::Value) -> PyResult<Py<PyAny>> {
    Ok(match v {
        serde_json::Value::Null => py.None(),
        serde_json::Value::Bool(b) => b.into_pyobject(py)?.to_owned().into_any().unbind(),
        serde_json::Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                i.into_pyobject(py)?.into_any().unbind()
            } else if let Some(u) = n.as_u64() {
                u.into_pyobject(py)?.into_any().unbind()
            } else {
                n.as_f64().unwrap_or(0.0).into_pyobject(py)?.into_any().unbind()
            }
        }
        serde_json::Value::String(s) => s.into_pyobject(py)?.into_any().unbind(),
        serde_json::Value::Array(arr) => {
            let list = PyList::empty(py);
            for item in arr {
                list.append(value_to_py(py, item)?)?;
            }
            list.into_any().unbind()
        }
        serde_json::Value::Object(map) => {
            let dict = PyDict::new(py);
            for (k, val) in map {
                dict.set_item(k, value_to_py(py, val)?)?;
            }
            dict.into_any().unbind()
        }
    })
}

fn to_py<T: serde::Serialize>(py: Python<'_>, v: &T) -> PyResult<Py<PyAny>> {
    let val = serde_json::to_value(v).map_err(err)?;
    value_to_py(py, &val)
}

/// Converte um slice `f32` channel-major `[nch × ns]` para `numpy.ndarray`
/// (quando `numpy` está instalado) ou `list[list[float]]` como fallback.
fn f32_to_numpy_or_list(py: Python<'_>, data: &[f32], nch: usize, ns: usize) -> PyResult<Py<PyAny>> {
    if let Ok(np) = py.import("numpy") {
        let raw: Vec<u8> = {
            #[cfg(target_endian = "little")]
            {
                let slice = unsafe {
                    std::slice::from_raw_parts(data.as_ptr() as *const u8, data.len() * 4)
                };
                slice.to_vec()
            }
            #[cfg(not(target_endian = "little"))]
            {
                let mut b = Vec::with_capacity(data.len() * 4);
                for &x in data {
                    b.extend_from_slice(&x.to_le_bytes());
                }
                b
            }
        };
        let py_bytes = PyBytes::new(py, &raw);
        let arr1d = np.call_method1("frombuffer", (py_bytes, "<f4"))?;
        let arr2d = arr1d.call_method1("reshape", ((nch, ns),))?.call_method0("copy")?;
        return Ok(arr2d.unbind());
    }
    let outer = PyList::empty(py);
    for c in 0..nch {
        let row = PyList::new(py, &data[c * ns..(c + 1) * ns])?;
        outer.append(row)?;
    }
    Ok(outer.into_any().unbind())
}

/// Extrai uma matriz 2D `f32` channel-major `(nch, ns, Vec<f32>)` de um
/// `numpy.ndarray` ou `list[list[float]]`.
fn extract_2d_f32(py: Python<'_>, obj: &Bound<'_, PyAny>) -> PyResult<(usize, usize, Vec<f32>)> {
    if let Ok(np) = py.import("numpy") {
        if let Ok(arr) = np.call_method1("ascontiguousarray", (obj, "<f4")) {
            let shape: Vec<usize> = arr.getattr("shape")?.extract()?;
            if shape.len() != 2 {
                return Err(PyValueError::new_err(format!(
                    "esperado array 2D [canais, amostras], recebido shape {shape:?}"
                )));
            }
            let bytes: Vec<u8> = arr.call_method0("tobytes")?.extract()?;
            let n = shape[0] * shape[1];
            let mut out = vec![0f32; n];
            for (dst, chunk) in out.iter_mut().zip(bytes.chunks_exact(4)) {
                *dst = f32::from_le_bytes([chunk[0], chunk[1], chunk[2], chunk[3]]);
            }
            return Ok((shape[0], shape[1], out));
        }
    }
    let rows: Vec<Vec<f32>> = obj.extract()?;
    let nch = rows.len();
    let ns = rows.first().map(|r| r.len()).unwrap_or(0);
    if rows.iter().any(|r| r.len() != ns) {
        return Err(PyValueError::new_err("linhas da matriz 2D com comprimentos divergentes"));
    }
    let mut out = Vec::with_capacity(nch * ns);
    for r in rows {
        out.extend_from_slice(&r);
    }
    Ok((nch, ns, out))
}

/// Extrai matriz 2D `i16` channel-major `(nch, ns, Vec<i16>)` de NumPy/list.
fn extract_2d_i16(py: Python<'_>, obj: &Bound<'_, PyAny>) -> PyResult<(usize, usize, Vec<i16>)> {
    if let Ok(np) = py.import("numpy") {
        if let Ok(arr) = np.call_method1("ascontiguousarray", (obj, "<i2")) {
            let shape: Vec<usize> = arr.getattr("shape")?.extract()?;
            if shape.len() != 2 {
                return Err(PyValueError::new_err(format!(
                    "esperado array 2D [canais, amostras], recebido shape {shape:?}"
                )));
            }
            let bytes: Vec<u8> = arr.call_method0("tobytes")?.extract()?;
            let n = shape[0] * shape[1];
            let mut out = vec![0i16; n];
            for (dst, chunk) in out.iter_mut().zip(bytes.chunks_exact(2)) {
                *dst = i16::from_le_bytes([chunk[0], chunk[1]]);
            }
            return Ok((shape[0], shape[1], out));
        }
    }
    let rows: Vec<Vec<i16>> = obj.extract()?;
    let nch = rows.len();
    let ns = rows.first().map(|r| r.len()).unwrap_or(0);
    if rows.iter().any(|r| r.len() != ns) {
        return Err(PyValueError::new_err("linhas da matriz 2D com comprimentos divergentes"));
    }
    let mut out = Vec::with_capacity(nch * ns);
    for r in rows {
        out.extend_from_slice(&r);
    }
    Ok((nch, ns, out))
}

fn frame_to_py(py: Python<'_>, f: &neuralsgbd_core::Frame) -> PyResult<Py<PyAny>> {
    let dict = PyDict::new(py);
    dict.set_item("seq", f.seq)?;
    dict.set_item("device_ts_ns", f.device_ts_ns)?;
    dict.set_item("ingest_ts_ns", f.ingest_ts_ns)?;
    dict.set_item("n_channels", f.n_channels)?;
    dict.set_item("n_samples", f.n_samples)?;
    let nch = f.n_channels as usize;
    let ns = f.n_samples as usize;
    let data_obj = if let Ok(np) = py.import("numpy") {
        let mut raw = Vec::with_capacity(f.data.len() * 2);
        for &v in &f.data {
            raw.extend_from_slice(&v.to_le_bytes());
        }
        let py_bytes = PyBytes::new(py, &raw);
        let arr1d = np.call_method1("frombuffer", (py_bytes, "<i2"))?;
        arr1d.call_method1("reshape", ((nch, ns),))?.call_method0("copy")?.unbind()
    } else {
        let outer = PyList::empty(py);
        for c in 0..nch {
            outer.append(PyList::new(py, &f.data[c * ns..(c + 1) * ns])?)?;
        }
        outer.into_any().unbind()
    };
    dict.set_item("data", data_obj)?;
    Ok(dict.into_any().unbind())
}

/// Escritor de sessão ao vivo com flush assíncrono em background e acesso
/// direto ao `RingBuffer` in-memory para decodificadores closed-loop em Python.
#[pyclass(name = "SessionWriter")]
struct PySessionWriter {
    inner: Option<nsdb::service::SessionWriter>,
}

#[pymethods]
impl PySessionWriter {
    fn __enter__(slf: Py<Self>) -> Py<Self> {
        slf
    }

    #[pyo3(signature = (_exc_type=None, _exc_value=None, _traceback=None))]
    fn __exit__(
        &mut self,
        _exc_type: Option<Py<PyAny>>,
        _exc_value: Option<Py<PyAny>>,
        _traceback: Option<Py<PyAny>>,
    ) -> PyResult<bool> {
        if let Some(w) = self.inner.take() {
            w.finish().map_err(err)?;
        }
        Ok(false)
    }

    /// Insere um bloco 2D `[n_channels, n_samples]` (NumPy ou list) no hot path
    /// (`RingBuffer` + WAL) e despacha flushes completos em background.
    fn append_samples(&mut self, py: Python<'_>, device_ts_ns: i64, data: &Bound<'_, PyAny>) -> PyResult<()> {
        let (_nch, _ns, flat) = extract_2d_i16(py, data)?;
        let w = self.inner.as_mut().ok_or_else(|| PyValueError::new_err("SessionWriter já finalizado"))?;
        w.append_samples(device_ts_ns, &flat).map_err(err)
    }

    /// Snapshot imediato dos frames no `RingBuffer` em memória (closed-loop sem disco).
    fn ring_snapshot(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let w = self.inner.as_ref().ok_or_else(|| PyValueError::new_err("SessionWriter já finalizado"))?;
        let frames = w.ring().snapshot();
        let list = PyList::empty(py);
        for f in &frames {
            list.append(frame_to_py(py, f)?)?;
        }
        Ok(list.into_any().unbind())
    }

    /// Aguarda novos frames (`seq >= min_seq`) liberando o GIL via `Condvar` (< 1 ms).
    #[pyo3(signature = (min_seq, timeout_ms=100))]
    fn wait_since(&self, py: Python<'_>, min_seq: u64, timeout_ms: u64) -> PyResult<Py<PyAny>> {
        let w = self.inner.as_ref().ok_or_else(|| PyValueError::new_err("SessionWriter já finalizado"))?;
        let ring = w.ring();
        let frames = py.detach(move || ring.wait_since(min_seq, std::time::Duration::from_millis(timeout_ms)));
        let list = PyList::empty(py);
        for f in &frames {
            list.append(frame_to_py(py, f)?)?;
        }
        Ok(list.into_any().unbind())
    }

    /// Finaliza a sessão, aguarda o flush assíncrono em background e retorna `RecordReport`.
    fn finish(&mut self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let w = self.inner.take().ok_or_else(|| PyValueError::new_err("SessionWriter já finalizado"))?;
        let rep = w.finish().map_err(err)?;
        to_py(py, &rep)
    }
}

#[pyclass(name = "Database")]
struct PyDatabase {
    db: Database,
}

#[pymethods]
impl PyDatabase {
    #[new]
    #[pyo3(signature = (path))]
    fn new(path: String) -> PyResult<Self> {
        let db = Database::open(path).map_err(err)?;
        Ok(Self { db })
    }

    fn __enter__(slf: Py<Self>) -> Py<Self> {
        slf
    }

    #[pyo3(signature = (_exc_type=None, _exc_value=None, _traceback=None))]
    fn __exit__(
        &self,
        _exc_type: Option<Py<PyAny>>,
        _exc_value: Option<Py<PyAny>>,
        _traceback: Option<Py<PyAny>>,
    ) -> bool {
        false
    }

    fn path(&self) -> String {
        self.db.path().display().to_string()
    }

    fn status(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        to_py(py, &self.db.status().map_err(err)?)
    }

    fn verify(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        to_py(py, &self.db.verify().map_err(err)?)
    }

    fn compact(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        to_py(py, &self.db.compact().map_err(err)?)
    }

    fn backup(&self, py: Python<'_>, dest: String) -> PyResult<Py<PyAny>> {
        to_py(py, &self.db.backup(dest).map_err(err)?)
    }

    /// Ingere EEG sintético determinístico; retorna dict nativo (IngestReport).
    #[pyo3(signature = (channels=64, sample_rate_hz=1000, seconds=10))]
    fn ingest_synthetic_default(
        &self,
        py: Python<'_>,
        channels: usize,
        sample_rate_hz: usize,
        seconds: usize,
    ) -> PyResult<Py<PyAny>> {
        let r = self.db.ingest_synthetic_default(channels, sample_rate_hz, seconds).map_err(err)?;
        to_py(py, &r)
    }

    /// Ingere uma matriz 2D NumPy/list `[n_channels, n_samples]` em µV/mV com
    /// escala física automática (`scale_uv`/`offset_uv`) por canal.
    #[pyo3(signature = (session_id, data, sample_rate_hz, channel_names=None, subject_id="S01", protocol="ARRAY", flush_seconds=4))]
    #[allow(clippy::too_many_arguments)]
    fn ingest_array(
        &self,
        py: Python<'_>,
        session_id: String,
        data: &Bound<'_, PyAny>,
        sample_rate_hz: f64,
        channel_names: Option<Vec<String>>,
        subject_id: &str,
        protocol: &str,
        flush_seconds: usize,
    ) -> PyResult<Py<PyAny>> {
        let (nch, _ns, flat) = extract_2d_f32(py, data)?;
        let names = channel_names.unwrap_or_else(|| (1..=nch).map(|i| format!("CH{i:03}")).collect());
        if names.len() != nch {
            return Err(PyValueError::new_err(format!(
                "channel_names tem {} nomes, mas array tem {nch} canais",
                names.len()
            )));
        }
        let r = self
            .db
            .ingest_array_f32(&session_id, subject_id, protocol, &names, sample_rate_hz, &flat, flush_seconds)
            .map_err(err)?;
        to_py(py, &r)
    }

    /// Importa automaticamente `.edf`, `.bdf`, `.csv` ou diretório Zarr v2.
    #[pyo3(signature = (path, session_id="sess-imp-001", subject_id="S001", protocol="IMPORT", rate=None, flush_seconds=4))]
    fn import_file(
        &self,
        py: Python<'_>,
        path: String,
        session_id: &str,
        subject_id: &str,
        protocol: &str,
        rate: Option<f64>,
        flush_seconds: usize,
    ) -> PyResult<Py<PyAny>> {
        let v = self
            .db
            .import_auto(path, session_id, subject_id, protocol, rate, flush_seconds)
            .map_err(err)?;
        value_to_py(py, &v)
    }

    /// Exporta uma sessão para `.csv` ou `.npy` (NumPy 2D float32 µV).
    #[pyo3(signature = (session_id, dest, channels=None, start_s=None, end_s=None))]
    fn export_signal(
        &self,
        py: Python<'_>,
        session_id: String,
        dest: String,
        channels: Option<Vec<String>>,
        start_s: Option<f64>,
        end_s: Option<f64>,
    ) -> PyResult<Py<PyAny>> {
        let r = self
            .db
            .export_signal(&session_id, dest, channels.as_deref(), start_s, end_s)
            .map_err(err)?;
        to_py(py, &r)
    }

    /// Lê sinal físico em µV (`numpy.ndarray` `[n_channels, n_samples]` float32
    /// quando NumPy está instalado) com filtro opcional de canais e tempo.
    #[pyo3(signature = (session_id, channels=None, start_s=None, end_s=None))]
    fn read_signal(
        &self,
        py: Python<'_>,
        session_id: String,
        channels: Option<Vec<String>>,
        start_s: Option<f64>,
        end_s: Option<f64>,
    ) -> PyResult<Py<PyAny>> {
        let sig = self
            .db
            .read_signal(&session_id, channels.as_deref(), start_s, end_s)
            .map_err(err)?;
        let dict = PyDict::new(py);
        dict.set_item("session_id", &sig.session_id)?;
        dict.set_item("channel_names", &sig.channel_names)?;
        dict.set_item("sample_rate_hz", sig.sample_rate_hz)?;
        dict.set_item("start_device_ts_ns", sig.start_device_ts_ns)?;
        dict.set_item("n_samples", sig.n_samples)?;
        let arr = f32_to_numpy_or_list(py, &sig.data_uv, sig.channel_names.len(), sig.n_samples)?;
        dict.set_item("data", arr)?;
        Ok(dict.into_any().unbind())
    }

    /// Janelas com pruning por zone map, CAR opcional e recorte canal/tempo; retorna dict nativo.
    #[pyo3(signature = (session_id, duration_s=1.0, step_s=1.0, max_clipping=0.01, car=false, exclude=None, channels=None, start_s=None, end_s=None))]
    #[allow(clippy::too_many_arguments)]
    fn query_windows(
        &self,
        py: Python<'_>,
        session_id: String,
        duration_s: f64,
        step_s: f64,
        max_clipping: f64,
        car: bool,
        exclude: Option<Vec<String>>,
        channels: Option<Vec<String>>,
        start_s: Option<f64>,
        end_s: Option<f64>,
    ) -> PyResult<Py<PyAny>> {
        let opts = nsdb::service::QueryWindowsOpts {
            duration_s,
            step_s,
            max_clipping,
            car,
            exclude_car: exclude.unwrap_or_else(|| vec!["EOG".into()]),
            channels,
            start_s,
            end_s,
        };
        let r = self.db.query_windows_with_opts(&session_id, &opts).map_err(err)?;
        to_py(py, &r)
    }

    #[pyo3(signature = (session_id=None))]
    fn segments(&self, py: Python<'_>, session_id: Option<String>) -> PyResult<Py<PyAny>> {
        to_py(py, &self.db.segments(session_id.as_deref()).map_err(err)?)
    }

    fn sessions(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        to_py(py, &self.db.sessions().map_err(err)?)
    }

    fn subjects(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        to_py(py, &self.db.subjects().map_err(err)?)
    }

    #[pyo3(signature = (subject_id=None))]
    fn assessments(&self, py: Python<'_>, subject_id: Option<String>) -> PyResult<Py<PyAny>> {
        to_py(py, &self.db.assessments(subject_id.as_deref()).map_err(err)?)
    }

    #[pyo3(signature = (session_id, at_seconds, kind="event", payload=None, supersedes=None))]
    fn annotate(
        &self,
        session_id: String,
        at_seconds: f64,
        kind: &str,
        payload: Option<String>,
        supersedes: Option<String>,
    ) -> PyResult<i64> {
        self.db
            .annotate(
                &session_id,
                at_seconds,
                kind,
                payload.as_deref().unwrap_or("{}"),
                supersedes.as_deref(),
            )
            .map_err(err)
    }

    #[pyo3(signature = (session_id, as_of=None))]
    fn annotations(&self, py: Python<'_>, session_id: String, as_of: Option<String>) -> PyResult<Py<PyAny>> {
        to_py(py, &self.db.annotations(&session_id, as_of.as_deref()).map_err(err)?)
    }

    #[pyo3(signature = (primary, secondary, target_rate=None))]
    fn align_sessions(
        &self,
        py: Python<'_>,
        primary: String,
        secondary: String,
        target_rate: Option<f64>,
    ) -> PyResult<Py<PyAny>> {
        to_py(py, &self.db.align_sessions(&primary, &secondary, target_rate).map_err(err)?)
    }

    /// SPLIT BY subject determinístico; retorna dict nativo (SplitResult).
    #[pyo3(signature = (ratio_train=0.8, seed=42))]
    fn split_by_subject(&self, py: Python<'_>, ratio_train: f64, seed: u64) -> PyResult<Py<PyAny>> {
        to_py(py, &self.db.split_by_subject(ratio_train, seed).map_err(err)?)
    }

    #[pyo3(signature = (session_id, segment_seq=0, window_index=0, k=5))]
    fn similar_windows(
        &self,
        py: Python<'_>,
        session_id: String,
        segment_seq: u64,
        window_index: usize,
        k: usize,
    ) -> PyResult<Py<PyAny>> {
        to_py(py, &self.db.similar_windows(&session_id, segment_seq, window_index, k).map_err(err)?)
    }

    #[pyo3(signature = (session_id, frames=10))]
    fn tail_frames(&self, py: Python<'_>, session_id: String, frames: usize) -> PyResult<Py<PyAny>> {
        to_py(py, &self.db.tail_frames(&session_id, frames).map_err(err)?)
    }

    /// Registra unidade neural; retorna o unit_id.
    #[pyo3(signature = (session, channel, area=None, quality=None))]
    fn register_unit(
        &self,
        session: String,
        channel: String,
        area: Option<String>,
        quality: Option<f64>,
    ) -> PyResult<String> {
        let u = self
            .db
            .register_unit(&session, &channel, area.as_deref().unwrap_or(""), quality)
            .map_err(err)?;
        Ok(u.unit_id)
    }

    fn add_spikes_seconds(&self, unit_id: String, offsets_s: Vec<f64>) -> PyResult<usize> {
        self.db.add_spikes_seconds(&unit_id, &offsets_s).map_err(err)
    }

    #[pyo3(signature = (session, offset_s, channel, amplitude_ua=None, freq_hz=None, width_ms=None))]
    fn add_stimulation_pulse(
        &self,
        py: Python<'_>,
        session: String,
        offset_s: f64,
        channel: String,
        amplitude_ua: Option<f64>,
        freq_hz: Option<f64>,
        width_ms: Option<f64>,
    ) -> PyResult<Py<PyAny>> {
        let p = self
            .db
            .add_stimulation_pulse(&session, offset_s, &channel, amplitude_ua, freq_hz, width_ms)
            .map_err(err)?;
        to_py(py, &p)
    }

    /// Abre um `SessionWriter` streaming com flush assíncrono em background
    /// e `RingBuffer` acessível para closed-loop no mesmo processo.
    #[pyo3(signature = (session_id, channel_names, sample_rate_hz, subject_id="S01", protocol="LIVE", flush_seconds=4, wal_sync_every_frames=16))]
    #[allow(clippy::too_many_arguments)]
    fn open_session(
        &self,
        session_id: String,
        channel_names: Vec<String>,
        sample_rate_hz: f64,
        subject_id: &str,
        protocol: &str,
        flush_seconds: usize,
        wal_sync_every_frames: usize,
    ) -> PyResult<PySessionWriter> {
        let w = nsdb::service::SessionWriter::open(
            self.db.path(),
            &session_id,
            subject_id,
            protocol,
            &channel_names,
            sample_rate_hz,
            flush_seconds,
            wal_sync_every_frames,
        )
        .map_err(err)?;
        Ok(PySessionWriter { inner: Some(w) })
    }

    /// Publica 1 frame ao vivo diretamente no `LiveHub` + WAL (baixa latência).
    fn ingest_live_frame(
        &self,
        py: Python<'_>,
        session_id: String,
        device_ts_ns: i64,
        data: &Bound<'_, PyAny>,
    ) -> PyResult<Py<PyAny>> {
        let (nch, ns, flat) = extract_2d_i16(py, data)?;
        let summary = nsdb::service::ingest_live_frame(
            self.db.path(),
            &session_id,
            device_ts_ns,
            nch as u16,
            ns as u16,
            flat,
        )
        .map_err(err)?;
        to_py(py, &summary)
    }

    /// Retorna o sinal como `pyarrow.Table` (zero-copy sobre NumPy: coluna
    /// `device_ts_ns` int64 + 1 coluna float32 em µV por canal).
    /// Compatível com DuckDB, Polars (`pl.from_arrow`) e Pandas (`.to_pandas()`).
    #[pyo3(signature = (session_id, channels=None, start_s=None, end_s=None))]
    fn to_arrow(
        &self,
        py: Python<'_>,
        session_id: String,
        channels: Option<Vec<String>>,
        start_s: Option<f64>,
        end_s: Option<f64>,
    ) -> PyResult<Py<PyAny>> {
        let pa = py.import("pyarrow").map_err(|_| {
            PyValueError::new_err("to_arrow requer o pacote Python 'pyarrow' instalado (pip install pyarrow)")
        })?;
        let np = py.import("numpy").map_err(|_| {
            PyValueError::new_err("to_arrow requer o pacote Python 'numpy' instalado (pip install numpy)")
        })?;
        let sig = self
            .db
            .read_signal(&session_id, channels.as_deref(), start_s, end_s)
            .map_err(err)?;
        let nch = sig.channel_names.len();
        let ns = sig.n_samples;
        let dt_ns = 1e9 / sig.sample_rate_hz.max(1e-9);
        let ts_vec: Vec<i64> = (0..ns)
            .map(|i| sig.start_device_ts_ns + (i as f64 * dt_ns) as i64)
            .collect();
        let cols = PyDict::new(py);
        cols.set_item("device_ts_ns", np.call_method1("array", (ts_vec, "int64"))?)?;
        let arr2d = f32_to_numpy_or_list(py, &sig.data_uv, nch, ns)?;
        let arr_bound = arr2d.bind(py);
        for (i, name) in sig.channel_names.iter().enumerate() {
            cols.set_item(name, arr_bound.get_item(i)?)?;
        }
        Ok(pa.call_method1("table", (cols,))?.unbind())
    }

    /// Retorna resultados de `query_windows` diretamente como `pyarrow.Table`.
    #[pyo3(signature = (session_id, duration_s=1.0, step_s=1.0, max_clipping=0.01, car=false, exclude=None, channels=None, start_s=None, end_s=None))]
    #[allow(clippy::too_many_arguments)]
    fn windows_to_arrow(
        &self,
        py: Python<'_>,
        session_id: String,
        duration_s: f64,
        step_s: f64,
        max_clipping: f64,
        car: bool,
        exclude: Option<Vec<String>>,
        channels: Option<Vec<String>>,
        start_s: Option<f64>,
        end_s: Option<f64>,
    ) -> PyResult<Py<PyAny>> {
        let pa = py.import("pyarrow").map_err(|_| {
            PyValueError::new_err("windows_to_arrow requer 'pyarrow' instalado (pip install pyarrow)")
        })?;
        let opts = nsdb::service::QueryWindowsOpts {
            duration_s,
            step_s,
            max_clipping,
            car,
            exclude_car: exclude.unwrap_or_else(|| vec!["EOG".into()]),
            channels,
            start_s,
            end_s,
        };
        let r = self.db.query_windows_with_opts(&session_id, &opts).map_err(err)?;
        let cols = PyDict::new(py);
        cols.set_item("segment_seq", r.windows.iter().map(|w| w.segment_seq).collect::<Vec<_>>())?;
        cols.set_item("window_index", r.windows.iter().map(|w| w.window_index).collect::<Vec<_>>())?;
        cols.set_item("start_sample", r.windows.iter().map(|w| w.start_sample).collect::<Vec<_>>())?;
        cols.set_item("start_device_ts_ns", r.windows.iter().map(|w| w.start_device_ts_ns).collect::<Vec<_>>())?;
        cols.set_item("channels_used", r.windows.iter().map(|w| w.channels_used).collect::<Vec<_>>())?;
        cols.set_item("mean_rms", r.windows.iter().map(|w| w.mean_rms).collect::<Vec<_>>())?;
        cols.set_item("max_clipping_ratio", r.windows.iter().map(|w| w.max_clipping_ratio).collect::<Vec<_>>())?;
        cols.set_item("bandpower_delta", r.windows.iter().map(|w| w.bandpower_mean[0]).collect::<Vec<_>>())?;
        cols.set_item("bandpower_theta", r.windows.iter().map(|w| w.bandpower_mean[1]).collect::<Vec<_>>())?;
        cols.set_item("bandpower_alpha", r.windows.iter().map(|w| w.bandpower_mean[2]).collect::<Vec<_>>())?;
        cols.set_item("bandpower_beta", r.windows.iter().map(|w| w.bandpower_mean[3]).collect::<Vec<_>>())?;
        cols.set_item("bandpower_gamma", r.windows.iter().map(|w| w.bandpower_mean[4]).collect::<Vec<_>>())?;
        Ok(pa.call_method1("table", (cols,))?.unbind())
    }

    /// Exporta a sessão diretamente como `mne.io.RawArray` (converte µV → Volts
    /// e anexa as anotações da sessão como `mne.Annotations`).
    #[pyo3(signature = (session_id, channels=None, start_s=None, end_s=None, ch_types="eeg"))]
    fn to_mne(
        &self,
        py: Python<'_>,
        session_id: String,
        channels: Option<Vec<String>>,
        start_s: Option<f64>,
        end_s: Option<f64>,
        ch_types: &str,
    ) -> PyResult<Py<PyAny>> {
        let mne = py.import("mne").map_err(|_| {
            PyValueError::new_err("to_mne requer o pacote Python 'mne' instalado (pip install mne)")
        })?;
        let sig = self
            .db
            .read_signal(&session_id, channels.as_deref(), start_s, end_s)
            .map_err(err)?;
        let nch = sig.channel_names.len();
        let ns = sig.n_samples;
        // MNE usa Volts (1 µV = 1e-6 V)
        let data_v: Vec<f32> = sig.data_uv.iter().map(|&x| x * 1e-6).collect();
        let arr_v = f32_to_numpy_or_list(py, &data_v, nch, ns)?;
        let info = mne.call_method1("create_info", (&sig.channel_names, sig.sample_rate_hz, ch_types))?;
        let raw = mne.getattr("io")?.call_method1("RawArray", (arr_v, info))?;
        if let Ok(anns) = self.db.annotations(&session_id, None) {
            if !anns.is_empty() {
                let onsets: Vec<f64> = anns
                    .iter()
                    .map(|a| (a.device_ts_ns - sig.start_device_ts_ns) as f64 / 1e9)
                    .collect();
                let durations = vec![0.0f64; anns.len()];
                let descriptions: Vec<String> = anns
                    .iter()
                    .map(|a| format!("{}:{}", a.kind, a.payload_json))
                    .collect();
                let mne_anns = mne.call_method1("Annotations", (onsets, durations, descriptions))?;
                raw.call_method1("set_annotations", (mne_anns,))?;
            }
        }
        Ok(raw.unbind())
    }

    /// Registra decodificador treinado; retorna dict nativo.
    #[pyo3(signature = (name, algorithm="wiener", trained_on_session="", params_json="{}"))]
    fn register_decoder(
        &self,
        py: Python<'_>,
        name: String,
        algorithm: &str,
        trained_on_session: &str,
        params_json: &str,
    ) -> PyResult<Py<PyAny>> {
        let d = self
            .db
            .register_decoder(&name, algorithm, trained_on_session, params_json)
            .map_err(err)?;
        to_py(py, &d)
    }

    // ---------- Neuralink N1 + Blindsight + Multi-taxa + HNSW Cross-Subject ----------
    #[pyo3(signature = (rig_id, channel_name, impedance_kohm=None, snr_db=None, status="active"))]
    fn record_electrode_health(
        &self,
        py: Python<'_>,
        rig_id: &str,
        channel_name: &str,
        impedance_kohm: Option<f64>,
        snr_db: Option<f64>,
        status: &str,
    ) -> PyResult<Py<PyAny>> {
        to_py(py, &self.db.record_electrode_health(rig_id, channel_name, impedance_kohm, snr_db, status).map_err(err)?)
    }

    #[pyo3(signature = (session_id, offset_s=0.0, temp_c=None, battery_pct=None, ble_packet_loss=None, charging_state="discharging"))]
    #[allow(clippy::too_many_arguments)]
    fn add_telemetry(
        &self,
        py: Python<'_>,
        session_id: &str,
        offset_s: f64,
        temp_c: Option<f64>,
        battery_pct: Option<f64>,
        ble_packet_loss: Option<f64>,
        charging_state: &str,
    ) -> PyResult<Py<PyAny>> {
        to_py(py, &self.db.add_telemetry(session_id, offset_s, temp_c, battery_pct, ble_packet_loss, charging_state).map_err(err)?)
    }

    #[pyo3(signature = (rig_id, channel_name, azimuth_deg, elevation_deg, threshold_ua, size_deg=1.0, saturation_ua=None, color_hint="white", supersedes_id=None))]
    #[allow(clippy::too_many_arguments)]
    fn calibrate_phosphene(
        &self,
        py: Python<'_>,
        rig_id: &str,
        channel_name: &str,
        azimuth_deg: f64,
        elevation_deg: f64,
        threshold_ua: f64,
        size_deg: f64,
        saturation_ua: Option<f64>,
        color_hint: &str,
        supersedes_id: Option<String>,
    ) -> PyResult<Py<PyAny>> {
        let r = self
            .db
            .calibrate_phosphene(
                rig_id, channel_name, azimuth_deg, elevation_deg, size_deg,
                threshold_ua, saturation_ua, color_hint, supersedes_id.as_deref(),
            )
            .map_err(err)?;
        to_py(py, &r)
    }

    #[pyo3(signature = (rig_id, as_of=None))]
    fn phosphene_map(&self, py: Python<'_>, rig_id: &str, as_of: Option<String>) -> PyResult<Py<PyAny>> {
        to_py(py, &self.db.phosphene_map(rig_id, as_of.as_deref()).map_err(err)?)
    }

    #[pyo3(signature = (session_id, offset_s, task_type, stimulus_json="{}", response_json="{}", correct=None, reaction_time_ms=None, bps=None, phosphene_map_version=None, decoder_id=None))]
    #[allow(clippy::too_many_arguments)]
    fn add_trial(
        &self,
        py: Python<'_>,
        session_id: &str,
        offset_s: f64,
        task_type: &str,
        stimulus_json: &str,
        response_json: &str,
        correct: Option<bool>,
        reaction_time_ms: Option<f64>,
        bps: Option<f64>,
        phosphene_map_version: Option<i64>,
        decoder_id: Option<String>,
    ) -> PyResult<Py<PyAny>> {
        let r = self
            .db
            .add_psychophysics_trial(
                session_id, offset_s, task_type, stimulus_json, response_json,
                correct, reaction_time_ms, bps, phosphene_map_version, decoder_id.as_deref(),
            )
            .map_err(err)?;
        to_py(py, &r)
    }

    #[pyo3(signature = (session_id, name, modality, sample_rate_hz, n_channels, metadata_json="{}"))]
    fn add_stream(
        &self,
        py: Python<'_>,
        session_id: &str,
        name: &str,
        modality: &str,
        sample_rate_hz: f64,
        n_channels: usize,
        metadata_json: &str,
    ) -> PyResult<Py<PyAny>> {
        to_py(py, &self.db.add_session_stream(session_id, name, modality, sample_rate_hz, n_channels, metadata_json).map_err(err)?)
    }

    /// Grava um segmento `.nss` (Neuralink Blindsight) a partir de uma lista JSON de `StimFrame`.
    #[pyo3(signature = (session_id, seq, frames_json, phosphene_map_version=1, electrode_area_um2=177.0))]
    fn write_stim_segment(
        &self,
        py: Python<'_>,
        session_id: &str,
        seq: u64,
        frames_json: &str,
        phosphene_map_version: i64,
        electrode_area_um2: f64,
    ) -> PyResult<Py<PyAny>> {
        let frames: Vec<neuralsgbd_storage::StimFrame> = serde_json::from_str(frames_json).map_err(err)?;
        let r = self
            .db
            .write_stim_segment(session_id, seq, phosphene_map_version, electrode_area_um2, &frames)
            .map_err(err)?;
        to_py(py, &r)
    }

    /// Grava um segmento `.nse` (Neuralink N1 spike-only/snippets).
    /// `channels` = lista de tuplas `(channel_idx, timestamps_ns, snippets_flat_i16, mean_snr)`.
    #[pyo3(signature = (session_id, seq, start_device_ts_ns, end_device_ts_ns, snippet_len, channel_names, channels))]
    #[allow(clippy::too_many_arguments)]
    fn write_spike_segment(
        &self,
        py: Python<'_>,
        session_id: &str,
        seq: u64,
        start_device_ts_ns: i64,
        end_device_ts_ns: i64,
        snippet_len: usize,
        channel_names: Vec<String>,
        channels: Vec<(usize, Vec<i64>, Vec<i16>, f32)>,
    ) -> PyResult<Py<PyAny>> {
        let chs: Vec<neuralsgbd_storage::ChannelSpikes> = channels
            .into_iter()
            .map(|(channel_idx, timestamps_ns, snippets, mean_snr)| neuralsgbd_storage::ChannelSpikes {
                channel_idx,
                timestamps_ns,
                snippets,
                mean_snr,
            })
            .collect();
        let r = self
            .db
            .write_spike_segment(
                session_id, seq, start_device_ts_ns, end_device_ts_ns, snippet_len, &channel_names, &chs,
            )
            .map_err(err)?;
        to_py(py, &r)
    }

    #[pyo3(signature = (ref_session, ref_segment_seq=0, ref_window_index=0, k=5))]
    fn similar_cross_subject(
        &self,
        py: Python<'_>,
        ref_session: &str,
        ref_segment_seq: u64,
        ref_window_index: usize,
        k: usize,
    ) -> PyResult<Py<PyAny>> {
        to_py(py, &self.db.similar_cross_subject(ref_session, ref_segment_seq, ref_window_index, k).map_err(err)?)
    }

    // ---------- v0.5.0: Arquivo único .nsdb, Backup Incremental, Retenção & Segurança ----------

    /// Empacota o banco inteiro em um arquivo `.nsdb` portátil com CRC32 + Zstd.
    fn pack(&self, py: Python<'_>, out_path: String) -> PyResult<Py<PyAny>> {
        to_py(py, &self.db.pack(&out_path).map_err(err)?)
    }

    /// Backup incremental consistente para `dest_dir`.
    fn backup_incremental(&self, py: Python<'_>, dest_dir: String) -> PyResult<Py<PyAny>> {
        to_py(py, &self.db.backup_incremental(&dest_dir).map_err(err)?)
    }

    /// Aplica política de retenção de sessões/dias (use `dry_run=True` para pré-visualizar).
    #[pyo3(signature = (keep_sessions=None, keep_days=None, dry_run=false))]
    fn apply_retention(
        &self,
        py: Python<'_>,
        keep_sessions: Option<usize>,
        keep_days: Option<u64>,
        dry_run: bool,
    ) -> PyResult<Py<PyAny>> {
        to_py(py, &self.db.apply_retention(keep_sessions, keep_days, dry_run).map_err(err)?)
    }

    /// Cria chave de API RBAC (`read` | `ingest` | `admin`); retorna `{"key": ..., "secret": ...}`.
    #[pyo3(signature = (name, role="read"))]
    fn create_api_key(&self, py: Python<'_>, name: &str, role: &str) -> PyResult<Py<PyAny>> {
        let r = nsdb::service::parse_role(role).map_err(err)?;
        let (key, secret) = self.db.create_api_key(name, r).map_err(err)?;
        to_py(py, &serde_json::json!({"key": key, "secret": secret}))
    }

    /// Lista eventos recentes da trilha de auditoria append-only (`audit_log`).
    #[pyo3(signature = (limit=50, action=None))]
    fn audit_log(&self, py: Python<'_>, limit: usize, action: Option<String>) -> PyResult<Py<PyAny>> {
        to_py(py, &self.db.audit_log(limit, action.as_deref()).map_err(err)?)
    }

    // ---------- v0.6.0: Codecs, BIDS, NWB 2.x, Zone Map de Sessão & EXPLAIN ANALYZE ----------

    #[pyo3(signature = (session_id=None, edf_path=None))]
    fn bench_codecs(
        &self,
        py: Python<'_>,
        session_id: Option<String>,
        edf_path: Option<String>,
    ) -> PyResult<Py<PyAny>> {
        let edf_p = edf_path.map(std::path::PathBuf::from);
        to_py(py, &self.db.bench_codecs(session_id.as_deref(), edf_p.as_deref()).map_err(err)?)
    }

    #[pyo3(signature = (session_id, bids_dir, modality="eeg"))]
    fn export_bids(&self, py: Python<'_>, session_id: String, bids_dir: String, modality: &str) -> PyResult<Py<PyAny>> {
        to_py(py, &self.db.export_bids(&session_id, &bids_dir, modality).map_err(err)?)
    }

    #[pyo3(signature = (bids_dir, flush_seconds=4))]
    fn import_bids(&self, py: Python<'_>, bids_dir: String, flush_seconds: usize) -> PyResult<Py<PyAny>> {
        to_py(py, &self.db.import_bids(&bids_dir, flush_seconds).map_err(err)?)
    }

    fn export_nwb_json(&self, py: Python<'_>, session_id: String, out_path: String) -> PyResult<Py<PyAny>> {
        to_py(py, &self.db.export_nwb_json(&session_id, &out_path).map_err(err)?)
    }

    /// Exporta diretamente para arquivo HDF5 `.nwb` usando `pynwb` (requer `pip install pynwb`).
    fn to_nwb(&self, py: Python<'_>, session_id: String, out_nwb_path: String) -> PyResult<String> {
        let sig = self.db.read_signal(&session_id, None, None, None).map_err(err)?;
        let nch = sig.channel_names.len();
        let ns = sig.n_samples;
        let np = py.import("numpy")?;
        let pynwb = py.import("pynwb").map_err(|_| {
            PyErr::new::<pyo3::exceptions::PyImportError, _>(
                "pynwb não instalado (instale com `pip install pynwb` ou use `export_nwb_json`)",
            )
        })?;
        let dt_mod = py.import("datetime")?;
        let tz_utc = dt_mod.getattr("timezone")?.getattr("utc")?;
        let now_dt = dt_mod.getattr("datetime")?.call_method1("now", (tz_utc,))?;

        // data shape [n_samples, n_channels] (convenção NWB ElectricalSeries)
        let flat = np.call_method1("array", (sig.data_uv,))?;
        let arr2d = flat.call_method1("reshape", ((nch, ns),))?.getattr("T")?;

        let kwargs = pyo3::types::PyDict::new(py);
        kwargs.set_item("session_description", format!("Neural-SGBD export ({session_id})"))?;
        kwargs.set_item("identifier", format!("nsdb-{session_id}"))?;
        kwargs.set_item("session_start_time", now_dt)?;
        let nwbfile = pynwb.getattr("NWBFile")?.call((), Some(&kwargs))?;

        let dev = nwbfile.call_method1("create_device", ("Neural-SGBD",))?;
        let eg_kw = pyo3::types::PyDict::new(py);
        eg_kw.set_item("name", "electrodes")?;
        eg_kw.set_item("description", "Neural-SGBD electrode group")?;
        eg_kw.set_item("location", "cortex")?;
        eg_kw.set_item("device", &dev)?;
        let egroup = nwbfile.call_method("create_electrode_group", (), Some(&eg_kw))?;
        for ch in &sig.channel_names {
            let ek = pyo3::types::PyDict::new(py);
            ek.set_item("location", ch.as_str())?;
            ek.set_item("group", &egroup)?;
            nwbfile.call_method("add_electrode", (), Some(&ek))?;
        }
        let region_kw = pyo3::types::PyDict::new(py);
        region_kw.set_item("region", (0..nch).collect::<Vec<usize>>())?;
        region_kw.set_item("description", "all channels")?;
        let region = nwbfile.call_method("create_electrode_table_region", (), Some(&region_kw))?;

        let es_kw = pyo3::types::PyDict::new(py);
        es_kw.set_item("name", "ElectricalSeries")?;
        es_kw.set_item("data", arr2d)?;
        es_kw.set_item("electrodes", region)?;
        es_kw.set_item("starting_time", 0.0f64)?;
        es_kw.set_item("rate", sig.sample_rate_hz)?;
        es_kw.set_item("conversion", 1e-6f64)?;
        let es = pynwb.getattr("ecephys")?.getattr("ElectricalSeries")?.call((), Some(&es_kw))?;
        nwbfile.call_method1("add_acquisition", (es,))?;

        let io_cls = pynwb.getattr("NWBHDF5IO")?;
        let io_obj = io_cls.call1((out_nwb_path.as_str(), "w"))?;
        io_obj.call_method1("write", (nwbfile,))?;
        io_obj.call_method0("close")?;
        Ok(out_nwb_path)
    }

    fn session_zone_map(&self, py: Python<'_>, session_id: String) -> PyResult<Py<PyAny>> {
        to_py(py, &self.db.session_zone_map(&session_id).map_err(err)?)
    }

    #[pyo3(signature = (session_id, duration_s=1.0, step_s=1.0, max_clipping=0.01, car=false))]
    fn explain_analyze(
        &self,
        py: Python<'_>,
        session_id: String,
        duration_s: f64,
        step_s: f64,
        max_clipping: f64,
        car: bool,
    ) -> PyResult<Py<PyAny>> {
        let opts = nsdb::service::QueryWindowsOpts {
            duration_s,
            step_s,
            max_clipping,
            car,
            ..Default::default()
        };
        to_py(py, &self.db.explain_analyze(&session_id, &opts).map_err(err)?)
    }
}

/// Extrai e verifica um container `.nsdb` para `dest_dir`.
#[pyfunction]
fn unpack(py: Python<'_>, archive_path: String, dest_dir: String) -> PyResult<Py<PyAny>> {
    to_py(py, &nsdb::Database::unpack(&archive_path, &dest_dir).map_err(err)?)
}

/// Avalia segurança eletroquímica (Shannon k ≤ 1.85 + balanço de carga) de um pulso bifásico.
#[pyfunction]
#[pyo3(signature = (phase1_ua, phase1_us, phase2_ua, phase2_us, electrode_area_um2=177.0))]
fn evaluate_stim_safety(
    py: Python<'_>,
    phase1_ua: f64,
    phase1_us: f64,
    phase2_ua: f64,
    phase2_us: f64,
    electrode_area_um2: f64,
) -> PyResult<Py<PyAny>> {
    to_py(py, &nsdb::service::evaluate_stim_safety(phase1_ua, phase1_us, phase2_ua, phase2_us, electrode_area_um2))
}

/// Abre (criando se necessário) um banco Neural-SGBD; suporta `with neuralsgbd.open(...) as db:`.
#[pyfunction]
fn open(path: String) -> PyResult<PyDatabase> {
    PyDatabase::new(path)
}

#[pymodule]
fn neuralsgbd(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<PyDatabase>()?;
    m.add_class::<PySessionWriter>()?;
    m.add_function(wrap_pyfunction!(open, m)?)?;
    m.add_function(wrap_pyfunction!(unpack, m)?)?;
    m.add_function(wrap_pyfunction!(evaluate_stim_safety, m)?)?;
    Ok(())
}
