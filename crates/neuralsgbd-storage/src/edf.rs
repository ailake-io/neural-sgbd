//! Leitor EDF/EDF+ mínimo (o necessário para EEG/BCI público, ex. PhysioNet
//! `eegmmidb`): cabeçalho, escala digital→física por canal, registros de dados
//! intercalados e canal `EDF Annotations` (TALs) separado.

use std::fs::File;
use std::io::{self, Read, Write};
use std::path::Path;

fn invalid(msg: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg.into())
}

#[derive(Debug, Clone)]
pub struct EdfData {
    pub patient_id: String,
    pub recording_id: String,
    /// `dd.mm.yy hh.mm.ss` como no cabeçalho.
    pub start_datetime: String,
    /// Nomes dos canais de sinal (sem o canal de anotações).
    pub channel_names: Vec<String>,
    pub sample_rate_hz: f64,
    /// Amostras por canal (já concatenado todos os registros).
    pub n_samples_per_channel: usize,
    /// Dados channel-major em microvolts inteiros (escala física do EDF).
    pub data: Vec<i16>,
    /// TALs do canal de anotações: (onset_s desde o início, texto).
    pub annotations: Vec<(f64, String)>,
    pub record_duration_s: f64,
    pub n_records: usize,
}

fn field(buf: &[u8], offset: usize, size: usize, idx: usize) -> String {
    let s = offset + idx * size;
    String::from_utf8_lossy(&buf[s..s + size]).trim().to_string()
}

fn parse_f64(buf: &[u8], offset: usize, size: usize, idx: usize, what: &str) -> io::Result<f64> {
    field(buf, offset, size, idx).parse::<f64>()
        .map_err(|_| invalid(format!("EDF: {what} inválido no canal {idx}")))
}

pub fn read_edf(path: impl AsRef<Path>) -> io::Result<EdfData> {
    let mut raw = Vec::new();
    File::open(path.as_ref())?.read_to_end(&mut raw)?;
    parse_edf(&raw)
}

pub fn parse_edf(raw: &[u8]) -> io::Result<EdfData> {
    if raw.len() < 256 {
        return Err(invalid("EDF: arquivo menor que o cabeçalho fixo"));
    }
    let head = &raw[..256];
    let version = field(head, 0, 8, 0);
    // BDF (BioSemi): byte 0xFF + "BIOSEMI", amostras de 24 bits little-endian.
    let is_bdf = head[0] == 0xFF;
    let bytes_per_sample = if is_bdf { 3 } else { 2 };
    if !is_bdf && !version.starts_with('0') {
        return Err(invalid(format!("EDF/BDF: versão não suportada '{version}'")));
    }
    let patient_id = field(head, 8, 80, 0);
    let recording_id = field(head, 88, 80, 0);
    let n_records_raw = field(head, 236, 8, 0);
    let record_duration_s: f64 = field(head, 244, 8, 0).parse()
        .map_err(|_| invalid("EDF: duração do registro inválida"))?;
    let ns: usize = field(head, 252, 4, 0).parse()
        .map_err(|_| invalid("EDF: nº de canais inválido"))?;
    // EDF+ usa header_bytes@184 e startdate de 16B; EDF clássico usa @188/20B.
    // Detecta pelo valor esperado (256 + 256*ns).
    let expected_hb = 256 + 256 * ns;
    let (header_bytes, start_size): (usize, usize) = [
        (field(head, 184, 8, 0).parse::<usize>().unwrap_or(0), 16usize),
        (field(head, 188, 8, 0).parse::<usize>().unwrap_or(0), 20usize),
    ]
    .into_iter()
    .find(|(hb, _)| *hb == expected_hb)
    .ok_or_else(|| invalid("EDF: header_bytes não bate com 256+256*ns (layout desconhecido)"))?;
    let start_datetime = field(head, 168, start_size, 0);
    if header_bytes < 256 + 256 * ns || raw.len() < header_bytes {
        return Err(invalid("EDF: header_bytes inconsistente com ns"));
    }
    let h = &raw[..header_bytes];
    // Blocos por campo, cada um com `ns` repetições (ordem da especificação EDF).
    let mut off = 256usize;
    let labels: Vec<String> = (0..ns).map(|i| field(h, off, 16, i)).collect();
    off += 16 * ns + 80 * ns; // labels + transducer
    off += 8 * ns; // physical dimension
    let phys_min: Vec<f64> = (0..ns).map(|i| parse_f64(h, off, 8, i, "phys_min")).collect::<io::Result<_>>()?;
    off += 8 * ns;
    let phys_max: Vec<f64> = (0..ns).map(|i| parse_f64(h, off, 8, i, "phys_max")).collect::<io::Result<_>>()?;
    off += 8 * ns;
    let dig_min: Vec<f64> = (0..ns).map(|i| parse_f64(h, off, 8, i, "dig_min")).collect::<io::Result<_>>()?;
    off += 8 * ns;
    let dig_max: Vec<f64> = (0..ns).map(|i| parse_f64(h, off, 8, i, "dig_max")).collect::<io::Result<_>>()?;
    off += 88 * ns; // dig_max (8/ns) + prefiltering (80/ns)
    let samples_per_record: Vec<usize> = (0..ns)
        .map(|i| field(h, off, 8, i).parse::<usize>().map_err(|_| invalid(format!("EDF: samples/record canal {i}"))))
        .collect::<io::Result<_>>()?;

    let is_annotation: Vec<bool> = labels.iter().map(|l| l.trim() == "EDF Annotations").collect();
    let signal_channels: Vec<usize> = (0..ns).filter(|&i| !is_annotation[i]).collect();
    if signal_channels.is_empty() {
        return Err(invalid("EDF: nenhum canal de sinal"));
    }
    let spr = samples_per_record[signal_channels[0]];
    if spr == 0 || signal_channels.iter().any(|&i| samples_per_record[i] != spr) {
        return Err(invalid("EDF: taxa de amostragem não-uniforme entre canais (não suportado no MVP)"));
    }
    let bytes_per_record: usize = samples_per_record.iter().sum::<usize>() * bytes_per_sample;
    let avail_records = (raw.len() - header_bytes) / bytes_per_record.max(1);
    let n_records: usize = if n_records_raw == "-1" {
        avail_records
    } else {
        n_records_raw.parse().map_err(|_| invalid("EDF: nº de registros inválido"))?
    };
    if header_bytes + n_records * bytes_per_record > raw.len() {
        return Err(invalid("EDF: arquivo truncado (registros além do fim)"));
    }
    let sample_rate_hz = spr as f64 / record_duration_s;
    let nch = signal_channels.len();
    let mut data = vec![0i16; nch * spr * n_records];
    let mut annotations: Vec<(f64, String)> = Vec::new();

    for rec in 0..n_records {
        let rec_start = header_bytes + rec * bytes_per_record;
        let mut pos = rec_start;
        for ch in 0..ns {
            let cnt = samples_per_record[ch];
            let seg = &raw[pos..pos + cnt * bytes_per_sample];
            pos += cnt * bytes_per_sample;
            if is_annotation[ch] {
                // TAL: textos terminados em \x00,\x14 separados por \x14\x00...
                let text = String::from_utf8_lossy(seg);
                for tal in text.split('\u{14}').map(|t| t.trim_matches('\0').trim()) {
                    if tal.is_empty() { continue; }
                    // formato: "+<onset>\x15<anotação>" — guardamos o texto útil
                    let onset: f64 = tal.trim_start_matches('+').split('\u{15}').next()
                        .and_then(|s| s.parse().ok()).unwrap_or(rec as f64 * record_duration_s);
                    let label = tal.split('\u{15}').nth(1).unwrap_or(tal).trim().to_string();
                    if !label.is_empty() {
                        annotations.push((onset, label));
                    }
                }
                continue;
            }
            let out_idx = signal_channels.iter().position(|&i| i == ch).unwrap();
            let scale = (phys_max[ch] - phys_min[ch]) / (dig_max[ch] - dig_min[ch]);
            for (j, bytes) in seg.chunks_exact(bytes_per_sample).enumerate() {
                let dig = if is_bdf {
                    let mut v = (bytes[0] as i32) | ((bytes[1] as i32) << 8) | ((bytes[2] as i32) << 16);
                    if v & 0x800000 != 0 {
                        v -= 0x1000000; // complemento de dois 24 bits
                    }
                    v as f64
                } else {
                    i16::from_le_bytes([bytes[0], bytes[1]]) as f64
                };
                let phys = (dig - dig_min[ch]) * scale + phys_min[ch];
                data[out_idx * spr * n_records + rec * spr + j] =
                    phys.round().clamp(i16::MIN as f64, i16::MAX as f64) as i16;
            }
        }
    }
    annotations.sort_by(|a, b| a.0.partial_cmp(&b.0).unwrap_or(std::cmp::Ordering::Equal));

    Ok(EdfData {
        patient_id,
        recording_id,
        start_datetime,
        channel_names: signal_channels.iter().map(|&i| labels[i].trim_end_matches('.').to_string()).collect(),
        sample_rate_hz,
        n_samples_per_channel: spr * n_records,
        data,
        annotations,
        record_duration_s,
        n_records,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tiny_edf() -> Vec<u8> {
        // 2 canais de sinal (sinais conhecidos) + anotações, 2 registros de 1s @10Hz
        let mut h = Vec::new();
        let put = |s: &str, w: usize, buf: &mut Vec<u8>| {
            let mut v = s.as_bytes().to_vec();
            v.resize(w, b' ');
            buf.extend_from_slice(&v[..w]);
        };
        put("0", 8, &mut h);
        put("PATIENT", 80, &mut h);
        put("START", 80, &mut h);
        put("01.01.2610.00.00", 16, &mut h); // EDF+: startdate 16B @168
        put(&((256 + 256 * 3).to_string()), 8, &mut h); // header_bytes @184
        put("", 44, &mut h); // reservado EDF+ (192..236)
        put("2", 8, &mut h); // records
        put("1", 8, &mut h); // duration
        put("3", 4, &mut h); // ns
        let fields: Vec<Vec<String>> = vec![
            vec!["Cz".into(), "Pz".into(), "EDF Annotations".into()],
            vec!["".into(); 3],
            vec!["uV".into(); 3],
            vec!["-100".into(); 3],
            vec!["100".into(); 3],
            vec!["-100".into(); 3],
            vec!["100".into(); 3],
            vec!["".into(); 3],
            vec!["10".into(), "10".into(), "20".into()],
            vec!["".into(); 3],
        ];
        let widths = [16usize, 80, 8, 8, 8, 8, 8, 80, 8, 32];
        for (fi, vals) in fields.iter().enumerate() {
            for v in vals {
                put(v, widths[fi], &mut h);
            }
        }
        assert_eq!(h.len(), 256 + 256 * 3);
        let mut out = h;
        for rec in 0..2i16 {
            for v in 0..10 {
                out.extend_from_slice(&(rec * 10 + v).to_le_bytes()); // Cz: 0..19
            }
            for _ in 0..10 {
                out.extend_from_slice(&(-5i16).to_le_bytes()); // Pz constante
            }
            let mut tal = Vec::new();
            tal.extend_from_slice(format!("+{}.0\u{15}T1\u{14}\u{14}", rec * 1).as_bytes());
            tal.resize(40, 0);
            out.extend_from_slice(&tal);
        }
        out
    }

    fn tiny_bdf() -> Vec<u8> {
        let mut h = Vec::new();
        let put = |s: &str, w: usize, buf: &mut Vec<u8>| {
            let mut v = s.as_bytes().to_vec();
            v.resize(w, b' ');
            buf.extend_from_slice(&v[..w]);
        };
        h.push(0xFF);
        h.extend_from_slice(b"BIOSEMI");
        put("PATIENT", 80, &mut h);
        put("START", 80, &mut h);
        put("01.01.26 10.00.00", 20, &mut h);
        put(&((256 + 256 * 3).to_string()), 8, &mut h);
        put("", 40, &mut h);
        put("2", 8, &mut h);
        put("1", 8, &mut h);
        put("3", 4, &mut h);
        let fields: Vec<Vec<String>> = vec![
            vec!["Cz".into(), "Pz".into(), "EDF Annotations".into()],
            vec!["".into(); 3],
            vec!["uV".into(); 3],
            vec!["-8388608".into(); 3],
            vec!["8388607".into(); 3],
            vec!["-8388608".into(); 3],
            vec!["8388607".into(); 3],
            vec!["".into(); 3],
            vec!["10".into(), "10".into(), "20".into()],
            vec!["".into(); 3],
        ];
        let widths = [16usize, 80, 8, 8, 8, 8, 8, 80, 8, 32];
        for (fi, vals) in fields.iter().enumerate() {
            for v in vals {
                put(v, widths[fi], &mut h);
            }
        }
        assert_eq!(h.len(), 256 + 256 * 3);
        let mut out = h;
        let put24 = |out: &mut Vec<u8>, v: i32| {
            let u = (v as u32) & 0xFFFFFF;
            out.extend_from_slice(&[u as u8, (u >> 8) as u8, (u >> 16) as u8]);
        };
        for rec in 0..2i32 {
            for v in 0..10 {
                put24(&mut out, rec * 10 + v - 5); // Cz: -5..4, 5..14
            }
            for _ in 0..10 {
                put24(&mut out, -1000); // Pz
            }
            let mut tal = Vec::new();
            tal.extend_from_slice(format!("+{}.0\u{15}T1\u{14}\u{14}", rec).as_bytes());
            tal.resize(60, 0);
            out.extend_from_slice(&tal);
        }
        out
    }

    #[test]
    fn parse_tiny_bdf_24bit() {
        let d = parse_edf(&tiny_bdf()).unwrap();
        assert_eq!(d.channel_names, vec!["Cz", "Pz"]);
        assert_eq!(d.sample_rate_hz, 10.0);
        assert_eq!(&d.data[0..5], &[-5, -4, -3, -2, -1]);
        assert_eq!(d.data[10], 5); // início do 2º registro no Cz
        assert_eq!(d.data[20], -1000); // Pz (escala ~1: dig range ≈ phys range)
        assert!((d.data[20] as i32 + 1000).abs() <= 1);
        assert_eq!(d.annotations.len(), 2);
    }

    #[test]
    fn parse_tiny_edf_escala_e_anotacoes() {
        let d = parse_edf(&tiny_edf()).unwrap();
        assert_eq!(d.channel_names, vec!["Cz", "Pz"]);
        assert_eq!(d.sample_rate_hz, 10.0);
        assert_eq!(d.n_samples_per_channel, 20);
        // Cz channel-major, escala 1:1 (phys range == dig range)
        assert_eq!(&d.data[0..5], &[0, 1, 2, 3, 4]);
        assert_eq!(d.data[10], 10); // início do 2º registro
        assert_eq!(d.data[20], -5); // Pz
        assert_eq!(d.annotations.len(), 2);
        assert_eq!(d.annotations[1].1, "T1");
    }

    #[test]
    fn write_edf_roundtrip() {
        let dir = std::env::temp_dir().join(format!("nsdb_edf_rt_{}.edf", std::process::id()));
        let chs = vec!["Cz".to_string(), "Pz".to_string()];
        let mut data = vec![0i16; 2 * 500];
        for i in 0..500 {
            data[i] = (i as i16) - 250;
            data[500 + i] = ((i as i16) % 40) * 10;
        }
        write_edf(&dir, "S01", "MI_TEST", &chs, 250.0, &data).unwrap();
        let back = read_edf(&dir).unwrap();
        assert_eq!(back.channel_names, chs);
        assert_eq!(back.sample_rate_hz, 250.0);
        assert_eq!(back.n_samples_per_channel, 500);
        assert_eq!(&back.data[..10], &data[..10]);
        let _ = std::fs::remove_file(&dir);
    }
}

/// Grava um sinal channel-major (`n_channels × n_samples`) em formato EDF padrão
/// (compatível com MNE-Python, EEGLAB, BIDS-Validator e `read_edf`).
pub fn write_edf(
    path: impl AsRef<Path>,
    patient_id: &str,
    recording_id: &str,
    channel_names: &[String],
    sample_rate_hz: f64,
    data: &[i16],
) -> io::Result<()> {
    let nch = channel_names.len();
    if nch == 0 {
        return Err(invalid("write_edf: nenhum canal"));
    }
    let total_per_ch = data.len() / nch;
    if total_per_ch == 0 {
        return Err(invalid("write_edf: nenhuma amostra"));
    }
    let spr = (sample_rate_hz.round() as usize).max(1);
    let n_records = (total_per_ch + spr - 1) / spr;
    let record_duration_s = spr as f64 / sample_rate_hz.max(1e-6);

    let mut h = Vec::with_capacity(256 + 256 * nch);
    let put = |s: &str, w: usize, buf: &mut Vec<u8>| {
        let mut v = s.as_bytes().to_vec();
        if v.len() > w { v.truncate(w); }
        v.resize(w, b' ');
        buf.extend_from_slice(&v);
    };
    put("0", 8, &mut h);
    put(patient_id, 80, &mut h);
    put(recording_id, 80, &mut h);
    put("01.01.2600.00.00", 16, &mut h);
    put(&(256 + 256 * nch).to_string(), 8, &mut h);
    put("", 44, &mut h);
    put(&n_records.to_string(), 8, &mut h);
    put(&format!("{record_duration_s:.6}"), 8, &mut h);
    put(&nch.to_string(), 4, &mut h);

    for name in channel_names { put(name, 16, &mut h); }
    for _ in 0..nch { put("Neural-SGBD", 80, &mut h); }
    for _ in 0..nch { put("uV", 8, &mut h); }
    for _ in 0..nch { put("-32768", 8, &mut h); }
    for _ in 0..nch { put("32767", 8, &mut h); }
    for _ in 0..nch { put("-32768", 8, &mut h); }
    for _ in 0..nch { put("32767", 8, &mut h); }
    for _ in 0..nch { put("", 80, &mut h); }
    for _ in 0..nch { put(&spr.to_string(), 8, &mut h); }
    for _ in 0..nch { put("", 32, &mut h); }

    if let Some(parent) = path.as_ref().parent() {
        if !parent.as_os_str().is_empty() {
            std::fs::create_dir_all(parent)?;
        }
    }
    let file = File::create(path.as_ref())?;
    let mut f = std::io::BufWriter::with_capacity(256 * 1024, file);
    f.write_all(&h)?;
    let mut rec_buf = vec![0u8; spr * 2];
    for rec in 0..n_records {
        let rec_start = rec * spr;
        let valid = total_per_ch.saturating_sub(rec_start).min(spr);
        for c in 0..nch {
            let base = c * total_per_ch + rec_start;
            #[cfg(target_endian = "little")]
            {
                if valid > 0 {
                    let src = unsafe {
                        std::slice::from_raw_parts(data.as_ptr().add(base) as *const u8, valid * 2)
                    };
                    rec_buf[..valid * 2].copy_from_slice(src);
                }
            }
            #[cfg(not(target_endian = "little"))]
            {
                for k in 0..valid {
                    rec_buf[k * 2..k * 2 + 2].copy_from_slice(&data[base + k].to_le_bytes());
                }
            }
            if valid < spr {
                rec_buf[valid * 2..].fill(0);
            }
            f.write_all(&rec_buf)?;
        }
    }
    f.flush()?;
    f.into_inner()
        .map_err(|e| e.into_error())?
        .sync_all()?;
    Ok(())
}
