//! Leitor Zarr v2 mínimo: array 2D `[canais × amostras]`, ordem C,
//! dtypes `<i2/<i4/<f4/<f8`, chunks com padding nas bordas.

use std::io;
use std::path::Path;

fn invalid(msg: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg.into())
}

pub struct ZarrData {
    pub n_channels: usize,
    pub n_samples: usize,
    /// Channel-major em f64 (conversão p/ i16 fica no serviço).
    pub data: Vec<f64>,
}

fn dtype_bytes(dtype: &str) -> io::Result<usize> {
    match dtype {
        "<i2" | "<u2" | ">i2" | ">u2" => Ok(2),
        "<i4" | "<u4" | "<f4" | ">i4" | ">u4" | ">f4" => Ok(4),
        "<i8" | "<u8" | "<f8" | ">i8" | ">u8" | ">f8" => Ok(8),
        other => Err(invalid(format!("Zarr: dtype não suportado '{other}'"))),
    }
}

fn decode_values(bytes: &[u8], dtype: &str, out: &mut [f64]) -> io::Result<()> {
    let bps = dtype_bytes(dtype)?;
    let be = dtype.starts_with('>');
    let get = |b: &[u8]| -> u64 {
        let mut v = 0u64;
        if be {
            for &x in b {
                v = (v << 8) | x as u64;
            }
        } else {
            for (i, &x) in b.iter().enumerate() {
                v |= (x as u64) << (8 * i);
            }
        }
        v
    };
    if bytes.len() < out.len() * bps {
        return Err(invalid("Zarr: chunk menor que o esperado"));
    }
    for (i, slot) in out.iter_mut().enumerate() {
        let raw = get(&bytes[i * bps..(i + 1) * bps]);
        *slot = match dtype {
            "<i2" | ">i2" => (raw as u16 as i16) as f64,
            "<u2" | ">u2" => raw as u16 as f64,
            "<i4" | ">i4" => (raw as u32 as i32) as f64,
            "<u4" | ">u4" => raw as u32 as f64,
            "<f4" | ">f4" => f32::from_bits(raw as u32) as f64,
            "<i8" | ">i8" => raw as i64 as f64,
            "<u8" | ">u8" => raw as f64,
            "<f8" | ">f8" => f64::from_bits(raw),
            _ => unreachable!(),
        };
    }
    Ok(())
}

pub fn read_zarr(path: impl AsRef<Path>) -> io::Result<ZarrData> {
    let dir = path.as_ref();
    let meta_text = std::fs::read_to_string(dir.join(".zarray"))
        .map_err(|e| io::Error::new(e.kind(), format!("Zarr: .zarray ilegível: {e}")))?;
    let meta: serde_json::Value = serde_json::from_str(&meta_text)
        .map_err(|e| invalid(format!("Zarr: .zarray JSON inválido: {e}")))?;
    let shape: Vec<usize> = meta["shape"].as_array()
        .ok_or_else(|| invalid("Zarr: shape ausente"))?
        .iter().map(|v| v.as_u64().unwrap_or(0) as usize).collect();
    if shape.len() != 2 {
        return Err(invalid(format!("Zarr: esperado array 2D [canais×amostras], shape={shape:?}")));
    }
    let chunks: Vec<usize> = meta["chunks"].as_array()
        .ok_or_else(|| invalid("Zarr: chunks ausente"))?
        .iter().map(|v| v.as_u64().unwrap_or(0) as usize).collect();
    let dtype = meta["dtype"].as_str().unwrap_or("<i2");
    let order = meta["order"].as_str().unwrap_or("C");
    if order != "C" {
        return Err(invalid(format!("Zarr: order '{order}' não suportado (só C)")));
    }
    let (nch, nsamp) = (shape[0], shape[1]);
    let (cc, cs) = (chunks[0].max(1), chunks[1].max(1));
    let mut data = vec![0f64; nch * nsamp];
    let grid_c = nch.div_ceil(cc);
    let grid_s = nsamp.div_ceil(cs);
    for gc in 0..grid_c {
        for gs in 0..grid_s {
            let f1 = dir.join(gc.to_string()).join(gs.to_string());
            let f2 = dir.join(format!("{gc}.{gs}"));
            let bytes = std::fs::read(&f1).or_else(|_| std::fs::read(&f2))
                .map_err(|e| invalid(format!("Zarr: chunk {gc}/{gs} ilegível: {e}")))?;
            let rows = cc.min(nch - gc * cc);
            let cols = cs.min(nsamp - gs * cs);
            // chunk pode vir com padding até o tamanho cheio do chunk
            let mut vals = vec![0f64; cc * cs];
            decode_values(&bytes, dtype, &mut vals)?;
            for r in 0..rows {
                for cidx in 0..cols {
                    data[(gc * cc + r) * nsamp + gs * cs + cidx] = vals[r * cs + cidx];
                }
            }
        }
    }
    Ok(ZarrData { n_channels: nch, n_samples: nsamp, data })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn le_zarr_tiny_i16_chunks_parciais() {
        let dir = std::env::temp_dir().join(format!("nsdb_zarr_test_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(dir.join("0")).unwrap();
        std::fs::create_dir_all(dir.join("1")).unwrap();
        std::fs::write(dir.join(".zarray"),
            r#"{"shape":[2,10],"chunks":[1,4],"dtype":"<i2","order":"C"}"#).unwrap();
        // canal0: 0..9, canal1: 100..109 — chunks de 4 com padding no último
        let put = |gc: usize, gs: usize, vals: &[i16]| {
            let mut b = Vec::new();
            for v in vals {
                b.extend_from_slice(&v.to_le_bytes());
            }
            std::fs::write(dir.join(gc.to_string()).join(gs.to_string()), b).unwrap();
        };
        put(0, 0, &[0, 1, 2, 3]);
        put(0, 1, &[4, 5, 6, 7]);
        put(0, 2, &[8, 9, 0, 0]);
        put(1, 0, &[100, 101, 102, 103]);
        put(1, 1, &[104, 105, 106, 107]);
        put(1, 2, &[108, 109, 0, 0]);
        let z = read_zarr(&dir).unwrap();
        assert_eq!((z.n_channels, z.n_samples), (2, 10));
        assert_eq!(z.data[0], 0.0);
        assert_eq!(z.data[9], 9.0);
        assert_eq!(z.data[10], 100.0);
        assert_eq!(z.data[19], 109.0);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
