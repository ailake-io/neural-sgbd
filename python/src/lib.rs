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
}

/// Abre (criando se necessário) um banco Neural-SGBD; suporta `with neuralsgbd.open(...) as db:`.
#[pyfunction]
fn open(path: String) -> PyResult<PyDatabase> {
    PyDatabase::new(path)
}

#[pymodule]
fn neuralsgbd(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<PyDatabase>()?;
    m.add_function(wrap_pyfunction!(open, m)?)?;
    Ok(())
}
