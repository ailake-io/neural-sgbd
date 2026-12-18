//! Cliente Arrow Flight SQL de teste contra `nsdb flight`.
//! Uso: cargo run -p neuralsgbd-datafusion --features datafusion --example flight_client -- http://127.0.0.1:7879

use arrow_flight::sql::client::FlightSqlServiceClient;
use futures::StreamExt;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let addr = std::env::args().nth(1).unwrap_or_else(|| "http://127.0.0.1:7879".to_string());
    let channel = tonic::transport::Channel::from_shared(addr.clone())?.connect().await?;
    let mut client = FlightSqlServiceClient::new(channel);
    let query = "SELECT session_id, count(*) AS n_janelas, avg(bandpower_alpha) AS alfa \
                 FROM signal_windows GROUP BY session_id ORDER BY session_id";
    let info = client.execute(query.to_string(), None).await?;
    let ticket = info.endpoint.first().and_then(|e| e.ticket.clone())
        .ok_or_else(|| anyhow::anyhow!("FlightInfo sem endpoint/ticket"))?;
    let mut stream = client.do_get(ticket).await?;
    let mut total = 0usize;
    while let Some(batch) = stream.next().await {
        let batch = batch?;
        total += batch.num_rows();
        println!("batch: {} linhas · schema: {:?}", batch.num_rows(), batch.schema());
        for row in 0..batch.num_rows() {
            let vals: Vec<String> = batch.columns().iter().map(|c| format!("{:?}", c)).collect();
            let _ = row;
            println!("  colunas(raw): {}", vals.join(", ").chars().take(120).collect::<String>());
        }
    }
    println!("total: {total} linhas via Flight SQL ✔");

    // Metadados Flight SQL: catálogos e tabelas
    for (label, info) in [
        ("catalogs", client.get_catalogs().await?),
        ("tables", client.get_tables(arrow_flight::sql::CommandGetTables::default()).await?),
        ("table_types", client.get_table_types().await?),
    ] {
        let ticket = info.endpoint.first().and_then(|e| e.ticket.clone())
            .ok_or_else(|| anyhow::anyhow!("{label}: sem endpoint"))?;
        let mut stream = client.do_get(ticket).await?;
        let mut n = 0usize;
        while let Some(batch) = stream.next().await {
            n += batch?.num_rows();
        }
        println!("metadados {label}: {n} linha(s) ✔");
    }
    Ok(())
}
