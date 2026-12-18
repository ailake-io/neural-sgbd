//! Bindings Python do Neural-SGBD (PyO3) — mesma API embutida tipo DuckDB.
//!
//! ```python
//! import neuralsgbd, json
//! db = neuralsgbd.Database("demo.nsdb")
//! report = json.loads(db.ingest_synthetic_default(64, 1000, 10))
//! windows = json.loads(db.query_windows("sess-demo-001", 1.0, 1.0, 0.01))
//! ```

use nsdb::Database;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;

type PyResult<T> = Result<T, PyErr>;

fn to_py<T: serde::Serialize>(v: &T) -> PyResult<String> {
    serde_json::to_string(v).map_err(|e| PyValueError::new_err(e.to_string()))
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
        let db = Database::open(path).map_err(|e| PyValueError::new_err(format!("{e:#}")))?;
        Ok(Self { db })
    }

    /// Ingere EEG sintético determinístico; retorna JSON (IngestReport).
    #[pyo3(signature = (channels=64, sample_rate_hz=1000, seconds=10))]
    fn ingest_synthetic_default(&self, channels: usize, sample_rate_hz: usize, seconds: usize) -> PyResult<String> {
        let r = self.db.ingest_synthetic_default(channels, sample_rate_hz, seconds)
            .map_err(|e| PyValueError::new_err(format!("{e:#}")))?;
        to_py(&r)
    }

    /// Janelas com pruning por zone map; retorna JSON (QueryWindowsResult).
    #[pyo3(signature = (session_id, duration_s=1.0, step_s=1.0, max_clipping=0.01))]
    fn query_windows(&self, session_id: String, duration_s: f64, step_s: f64, max_clipping: f64) -> PyResult<String> {
        let r = self.db.query_windows(&session_id, duration_s, step_s, max_clipping)
            .map_err(|e| PyValueError::new_err(format!("{e:#}")))?;
        to_py(&r)
    }

    /// SPLIT BY subject determinístico; retorna JSON (SplitResult).
    #[pyo3(signature = (ratio_train=0.8, seed=42))]
    fn split_by_subject(&self, ratio_train: f64, seed: u64) -> PyResult<String> {
        let r = self.db.split_by_subject(ratio_train, seed)
            .map_err(|e| PyValueError::new_err(format!("{e:#}")))?;
        to_py(&r)
    }

    /// Registra unidade neural; retorna o unit_id.
    #[pyo3(signature = (session, channel, area=None, quality=None))]
    fn register_unit(&self, session: String, channel: String, area: Option<String>, quality: Option<f64>) -> PyResult<String> {
        let u = self.db.register_unit(&session, &channel, area.as_deref().unwrap_or(""), quality)
            .map_err(|e| PyValueError::new_err(format!("{e:#}")))?;
        Ok(u.unit_id)
    }

    fn status(&self) -> PyResult<String> {
        let s = self.db.status().map_err(|e| PyValueError::new_err(format!("{e:#}")))?;
        to_py(&s)
    }

    fn path(&self) -> String {
        self.db.path().display().to_string()
    }
}

#[pymodule]
fn neuralsgbd(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<PyDatabase>()?;
    Ok(())
}
