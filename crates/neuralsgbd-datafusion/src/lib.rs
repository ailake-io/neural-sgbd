//! Adaptador DataFusion — ver `real.rs`. Sem a feature `datafusion`, este
//! crate é um stub leve (o binário padrão não carrega DataFusion: ADR-0008).

#[cfg(feature = "datafusion")]
mod real;
#[cfg(feature = "datafusion")]
pub use real::run_sql;
#[cfg(feature = "datafusion")]
pub use real::serve_flight;
#[cfg(feature = "datafusion")]
pub use real::serve_pgwire;

#[cfg(not(feature = "datafusion"))]
pub async fn run_sql(_db: &std::path::PathBuf, _query: &str) -> anyhow::Result<String> {
    anyhow::bail!("requer feature `datafusion` (cargo build --features datafusion)")
}
#[cfg(not(feature = "datafusion"))]
pub async fn serve_flight(_db: &std::path::PathBuf, _addr: &str) -> anyhow::Result<()> {
    anyhow::bail!("requer feature `datafusion` (cargo build --features datafusion)")
}
#[cfg(not(feature = "datafusion"))]
pub async fn serve_pgwire(_db: &std::path::PathBuf, _addr: &str) -> anyhow::Result<()> {
    anyhow::bail!("requer feature `datafusion` (cargo build --features datafusion)")
}
