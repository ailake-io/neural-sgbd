# Conectando equipamentos ao Neural-SGBD

Uma trait só (`NeuroSource`, crate `neuralsgbd-connectors`) alimenta o gravador
`nsdb record`: qualquer fonte vira WAL→segmentos→catálogo da mesma forma.

## Matriz de equipamentos

| Equipamento/família | Conexão típica | Caminho no Neural-SGBD | Estado |
|---|---|---|---|
| **OpenBCI Cyton/Daisy** (ADS1299) | USB serial 115200, pacotes `0xA0…0xC0` @250 Hz | `record --source openbci-serial:/dev/ttyUSB0` | ✅ parser testado (feature `serial`, requer libudev) |
| **OpenBCI WiFi Shield** | UDP, mesmo pacote Cyton | `record --source openbci-udp:0.0.0.0:12345` | ✅ loopback testado |
| **OpenBCI GUI** (exporta CSV/EDF) | arquivo | `record --source csv:…` ou `import-edf` | ✅ |
| **Intan** (RHD2000/RHX) | USB/SPI; RHX publica LSL e grava EDF/RHD | LSL→CSV (`scripts/lsl_to_csv.py`) ou EDF do RHX | ✅ via arquivo/LSL |
| **BrainProducts** (actiCHamp etc.) | USB; BrainVision Recorder grava EDF/BrainVision; LiveAmp publica LSL | `import-edf` / LSL→CSV | ✅ via arquivo |
| **g.tec** (Unicorn, g.HIamp) | BLE HID / USB; publica LSL | LSL→CSV | ✅ via LSL |
| **Muse** (InteraXon) | BLE; waves via app | exportação CSV → `record --source csv:` | ✅ via arquivo |
| **Neurosity Notion** | BLE + cloud/SDK | CSV/EDF exportado → ingestão por arquivo | ✅ via arquivo |
| **BITalino** | BLE/serial; OpenSignals exporta CSV/EDF | CSV / `import-edf` | ✅ via arquivo |
| **Emotiv EPOC** | BLE; Cortex API (WebSocket) | CSV exportado | ✅ via arquivo |
| **Qualquer via LSL em lab** | Lab Streaming Layer | `scripts/lsl_to_csv.py` → `record --source csv:` | ✅ ponte atual |

Status honesto: protocolos seriais/UDP **binários próprios** implementados e
testados com pacotes gravados/loopback para a família **OpenBCI**. Nos demais,
a integração universal de laboratório é **LSL** (o padrão que esses softwares
de aquisição já publicam) e **EDF** (formato de exportação universal) — ambos
chegam ao mesmo `NeuroSource`. BLE nativo por fabricante (Muse/Notion/Emotiv)
depende de SDKs/protocolos fechados por modelo e fica como conector futuro
atrás da mesma trait; não vendemos como pronto o que não foi testado com hardware.

## Exemplos

```bash
# OpenBCI Cyton (build com serial)
cargo build --release --features serial
./target/release/nsdb --db eeg.nsdb record --source openbci-serial:/dev/ttyUSB0 --session s1 --max-seconds 60

# OpenBCI WiFi Shield apontado para esta porta
./target/release/nsdb --db eeg.nsdb record --source openbci-udp:0.0.0.0:12345 --session s1

# CSV exportado por qualquer equipamento (colunas em µV, cabeçalho = canais)
./target/release/nsdb --db eeg.nsdb record --source csv:export.csv --rate 250 --session s1

# EDF de BrainProducts/g.tec/Intan/OpenBCI GUI
./target/release/nsdb --db eeg.nsdb import-edf --file session.edf --session s1 --subject S01

# Equipamento publicando LSL (Intan RHX, g.tec, BrainProducts LiveAmp, MuseLSL…)
pip install pylsl
python3 scripts/lsl_to_csv.py --stream-name "gUSBamp-1" --seconds 60 --out lsl.csv
./target/release/nsdb --db eeg.nsdb record --source csv:lsl.csv --rate 256 --session s1

./target/release/nsdb devices   # lista a matriz na CLI
```

## Simulação sem hardware

Ver [`docs/SIMULACAO.md`](SIMULACAO.md): OpenBCI virtual UDP (`examples/virtual_openbci.rs`),
Cyton via PTY (`scripts/sim_openbci_serial.py`), outlet LSL sintético
(`scripts/sim_lsl_outlet.py`) e ensaio completo estilo Nicolelis
(`scripts/sim_nicolelis_protocol.py`, 8/8 asserts) — todos provados ponta-a-ponta.

## Validação LSL (ambiente atual, 2026-12)

`scripts/lsl_to_csv.py` foi corrigido p/ a API do `pylsl` 1.20 (`resolve_streams(wait_time=…)`,
nomes de canal tolerantes a falha) e provado ponta-a-ponta com outlet sintético real:
LSL (250 Hz, 4 ch) → CSV → `record --source csv:` (933 amostras, 4 frames, 1 segmento ✔).
Não há liblsl de sistema nem equipamento físico neste ambiente (`ldconfig`/`lsusb` sem
dispositivos de neurodados): OpenBCI serial/UDP e LSL de fabricantes ficam validados por
protocolo (pacotes gravados/loopback/outlet sintético), não por hardware — item explícito do roadmap.

Notas:
- Unidades internas: **µV inteiros (i16)** — CSV em µV, EDF convertido pela escala
  física do cabeçalho, OpenBCI convertido do ADS1299 (0.02235 µV/count, ganho 24).
- O gravador atribui `ingest_ts` no momento da leitura e estima o **drift** do
  relógio do dispositivo por segmento (regressão device×ingest).
- Gravação contínua sobe para a UI web (`serve`) via catálogo/segmentos: sessões
  gravadas aparecem na lista assim que o primeiro segmento (4 s) é flushado.
