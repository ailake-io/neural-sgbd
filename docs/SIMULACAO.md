# Simulação de hardware/dispositivos — como testar sem equipamento

Tudo o que o banco faz com hardware real (exceto o transiente elétrico em si)
pode ser simulado nos protocolos reais: pacotes OpenBCI byte a byte, serial via
PTY, streams LSL de verdade e sessões concorrentes multi-dispositivo.

## 1. OpenBCI WiFi (UDP) — dispositivo virtual em Rust

```bash
# terminal 1: gravador escutando UDP
./target/release/nsdb --db sim.nsdb record --source openbci-udp:127.0.0.1:12345 \
    --session sim --max-seconds 30
# terminal 2: Cyton virtual (pacotes 0xA0…0xC0 reais a 250 Hz)
cargo run -p neuralsgbd-connectors --example virtual_openbci -- \
    --target 127.0.0.1:12345 --seconds 30 --rate 250
```
Provado: 750 pacotes → 30 frames × 25 amostras, segmentos `verify` OK.
O construtor `build_openbci_packet`/`uv_to_openbci_counts` (roundtrip testado)
fica na lib de conectores.

## 2. OpenBCI Cyton (serial USB) — PTY virtual em Python

```bash
cargo build --release --features serial
python3 scripts/sim_openbci_serial.py --db /tmp/sim-serial.nsdb --seconds 4
```
Cria par PTY, abre `nsdb record --source openbci-serial:<slave>` e escreve os
pacotes no master no ritmo de 250 Hz (incl. o `'b'` de begin). Provado:
1000 amostras, verify OK. Equivale, no lado do banco, a um USB-serial real.

## 3. LSL (Intan/g.tec/BrainProducts/Muse…) — outlet sintético real

```bash
pip install pylsl
python3 scripts/sim_lsl_outlet.py --seconds 5 --record-db /tmp/sim-lsl.nsdb
# ou contra um equipamento/software que já publica LSL:
python3 scripts/lsl_to_csv.py --stream-name "gUSBamp-1" --seconds 60 --out lsl.csv
./target/release/nsdb --db eeg.nsdb record --source csv:lsl.csv --rate 256 --session s1
```
Provado: outlet LSL (liblsl real via pylsl) → CSV → nsdb (933–1196 amostras).
`--pace` no `record --source csv:` faz replay em tempo real.

## 4. Ensaio completo estilo Nicolelis (Carmena 2003) — 8/8 asserts

```bash
python3 scripts/sim_nicolelis_protocol.py
```
Simula concorrentemente ensemble multi-área @1000Hz + sEMG @250Hz + joystick
@100Hz (timelines de ingestão sobrepostas de verdade), modos pole→brain,
trials, pulso de estimulação, unidade+spikes, `ALIGN_NEAREST` (2968 amostras
alinhadas de 3000), `SIGNAL_WINDOWS`, escala longitudinal e `SPLIT BY`.
Saída: checklist PASS/FAIL por requisito do protocolo (R1/R3/R6/R7/R8/R9).

## O que a simulação NÃO cobre
- Transiente elétrico/impedância/ruído real de eletrodo; fidelidade de ADC além do protocolo
- Latência fim-a-fim com atuador físico (robô/FES) — simuladores validam o caminho do banco
- BLE de fabricante (Muse/Notion/Emotiv): sem SDK público estável p/ simular aqui

Limite do ambiente atual (verificado): sem liblsl de sistema pré-instalada
(`pylsl` supre), sem USB de neurohardware — por isso PTY/UDP/outlet sintético.
