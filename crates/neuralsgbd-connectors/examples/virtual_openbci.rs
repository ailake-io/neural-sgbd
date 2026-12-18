//! Simulador de dispositivo OpenBCI (Cyton + WiFi Shield) — envia pacotes
//! binários reais de 33 bytes via UDP, sem precisar do hardware.
//!
//! Uso:
//!   cargo run -p neuralsgbd-connectors --example virtual_openbci -- \
//!       --target 127.0.0.1:12345 --seconds 30 --rate 250
//! E, em outro terminal:
//!   nsdb --db sim.nsdb record --source openbci-udp:0.0.0.0:12345 \
//!       --session sim --max-seconds 30

use neuralsgbd_connectors::{build_openbci_packet, uv_to_openbci_counts};
use std::net::UdpSocket;
use std::time::{Duration, Instant};

fn main() -> std::io::Result<()> {
    let args: Vec<String> = std::env::args().collect();
    let get = |flag: &str, default: &str| -> String {
        args.windows(2).find(|w| w[0] == flag).map(|w| w[1].clone()).unwrap_or_else(|| default.into())
    };
    let target = get("--target", "127.0.0.1:12345");
    let seconds: f64 = get("--seconds", "30").parse().unwrap_or(30.0);
    let rate: f64 = get("--rate", "250").parse().unwrap_or(250.0);
    // Chaos: perda/duplicação de pacotes e jitter (testes de robustez sem hardware)
    let loss_pct: f64 = get("--loss-pct", "0").parse().unwrap_or(0.0);
    let dup_pct: f64 = get("--dup-pct", "0").parse().unwrap_or(0.0);
    let jitter_ms: f64 = get("--jitter-ms", "0").parse().unwrap_or(0.0);
    let mut rng_state: u64 = 0x9E3779B97F4A7C15 ^ std::process::id() as u64;
    let mut next_f64 = move || {
        rng_state ^= rng_state << 13;
        rng_state ^= rng_state >> 7;
        rng_state ^= rng_state << 17;
        (rng_state % 10000) as f64 / 10000.0
    };
    let socket = UdpSocket::bind("0.0.0.0:0")?;
    let total = (rate * seconds) as u64;
    let period = Duration::from_secs_f64(1.0 / rate);
    let start = Instant::now();
    // pacotes em rajadas de 25 (batch típico do shield) a cada 100ms
    let mut sent = 0u64;
    while sent < total {
        let mut datagram = Vec::new();
        for _ in 0..25u64.min(total - sent) {
            let t = sent as f64 / rate;
            let mut counts = [0i32; 8];
            for c in 0..8 {
                let uv = 50.0 * (2.0 * std::f64::consts::PI * (8.0 + c as f64) * t).sin()
                    + 5.0 * (2.0 * std::f64::consts::PI * 50.0 * t).sin();
                counts[c] = uv_to_openbci_counts(uv);
            }
            let pkt = build_openbci_packet((sent % 256) as u8, &counts);
            sent += 1;
            if next_f64() * 100.0 < loss_pct {
                continue; // pacote perdido na rede
            }
            datagram.extend_from_slice(&pkt);
            if next_f64() * 100.0 < dup_pct {
                datagram.extend_from_slice(&pkt); // duplicado na rede
            }
        }
        if jitter_ms > 0.0 {
            let j = (next_f64() - 0.5) * 2.0 * jitter_ms;
            if j > 0.0 {
                std::thread::sleep(Duration::from_secs_f64(j / 1000.0));
            }
        }
        if !datagram.is_empty() {
            socket.send_to(&datagram, &target)?;
        }
        let elapsed = start.elapsed();
        let due = Duration::from_secs_f64(sent as f64 / rate);
        if due > elapsed {
            std::thread::sleep(due - elapsed);
        }
        let _ = period;
    }
    println!("virtual OpenBCI: {sent} pacotes enviados para {target} ✔");
    Ok(())
}
