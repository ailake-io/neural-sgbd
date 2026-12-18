//! Exemplo embutido tipo DuckDB: abra o banco no processo, sem servidor.
//! Rode com: cargo run --example demo_embedded

use neuralsgbd::Database;

fn main() -> anyhow::Result<()> {
    let db = Database::open("demo-embedded.nsdb")?;
    let report = db.ingest_synthetic_default(64, 1000, 10)?;
    println!(
        "ingestão: {} frames, {} segmentos, {:.2} MB/s",
        report.frames,
        report.segments.len(),
        report.throughput_mb_s
    );
    let windows = db.query_windows("sess-demo-001", 1.0, 1.0, 0.01)?;
    println!(
        "SIGNAL_WINDOWS: {} janela(s) · {} blocos lidos · {} podados (EXPLAIN)",
        windows.windows.len(),
        windows.explain.blocks_read,
        windows.explain.blocks_pruned
    );
    for w in windows.windows.iter().take(3) {
        println!(
            "  janela {} · RMS {:.1} µV · alfa {:.1}",
            w.window_index, w.mean_rms, w.bandpower_mean[2]
        );
    }
    Ok(())
}
