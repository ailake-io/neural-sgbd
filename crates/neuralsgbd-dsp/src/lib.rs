//! DSP vetorizável do motor: estatísticas por canal, bandpower espectral,
//! re-referenciamento CAR e janelas deslizantes (`SIGNAL_WINDOWS`).
//!
//! Sem dependências externas de FFT de propósito no MVP: FFT radix-2 própria
//! (Hann + zero-pad) bastando para sketches de banda. Trocar por `rustfft`/SIMD
//! é localizado porque a API pública não muda (Fase 5).

use neuralsgbd_core::ChannelStats;

/// Bandas do esboço espectral: [delta, theta, alpha/mu, beta, gamma] em Hz.
pub const BANDS_HZ: [(f64, f64); 5] =
    [(1.0, 4.0), (4.0, 8.0), (8.0, 13.0), (13.0, 30.0), (30.0, 80.0)];

const CLIPPING_THRESHOLD: i32 = 32760;

fn sums_scalar(samples: &[i16]) -> (f64, f64) {
    let (mut s0, mut s1, mut s2, mut s3) = (0.0f64, 0.0f64, 0.0f64, 0.0f64);
    let (mut q0, mut q1, mut q2, mut q3) = (0.0f64, 0.0f64, 0.0f64, 0.0f64);
    let mut chunks = samples.chunks_exact(4);
    for c in &mut chunks {
        let (a, b, cc, d) = (c[0] as f64, c[1] as f64, c[2] as f64, c[3] as f64);
        s0 += a; q0 += a * a;
        s1 += b; q1 += b * b;
        s2 += cc; q2 += cc * cc;
        s3 += d; q3 += d * d;
    }
    for &x in chunks.remainder() {
        let v = x as f64;
        s0 += v; q0 += v * v;
    }
    (s0 + s1 + s2 + s3, q0 + q1 + q2 + q3)
}

/// Σx/Σx² vetorizados: 8×i16 → 2×(4×f64), dois acumuladores __m256d.
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2,fma")]
unsafe fn sums_avx2(samples: &[i16]) -> (f64, f64) {
    use std::arch::x86_64::*;
    let mut acc_s = _mm256_setzero_pd();
    let mut acc_q = _mm256_setzero_pd();
    let n = samples.len();
    let mut i = 0usize;
    while i + 8 <= n {
        let v = _mm_loadu_si128(samples.as_ptr().add(i) as *const __m128i);
        let lo = _mm256_cvtepi32_pd(_mm_cvtepi16_epi32(v));
        let hi128 = _mm_loadu_si128(samples.as_ptr().add(i + 4) as *const __m128i);
        let hi = _mm256_cvtepi32_pd(_mm_cvtepi16_epi32(hi128));
        acc_s = _mm256_add_pd(acc_s, lo);
        acc_s = _mm256_add_pd(acc_s, hi);
        acc_q = _mm256_fmadd_pd(lo, lo, acc_q);
        acc_q = _mm256_fmadd_pd(hi, hi, acc_q);
        i += 8;
    }
    let hsum = |x: __m256d| -> f64 {
        let hi = _mm256_extractf128_pd::<1>(x);
        let lo = _mm256_castpd256_pd128(x);
        let s = _mm_add_pd(lo, hi);
        let s2 = _mm_add_sd(s, _mm_shuffle_pd::<1>(s, s));
        _mm_cvtsd_f64(s2)
    };
    let (mut sum, mut sumsq) = (hsum(acc_s), hsum(acc_q));
    while i < n {
        let v = samples[i] as f64;
        sum += v;
        sumsq += v * v;
        i += 1;
    }
    (sum, sumsq)
}

/// Estatísticas completas (zone map) de um canal.
pub fn channel_stats(samples: &[i16], sample_rate_hz: f64) -> ChannelStats {
    if samples.is_empty() || sample_rate_hz <= 0.0 {
        return ChannelStats::default();
    }
    let n = samples.len() as f64;
    // Somas (Σx, Σx²): AVX2 quando disponível (i16→f64 vetorizado, 2 lanes),
    // senão 4 acumuladores escalares parciais (determinístico).
    #[cfg(target_arch = "x86_64")]
    let (sum, sumsq) = if std::is_x86_feature_detected!("avx2") && std::is_x86_feature_detected!("fma") {
        // SAFETY: detectado em runtime.
        unsafe { sums_avx2(samples) }
    } else {
        sums_scalar(samples)
    };
    #[cfg(not(target_arch = "x86_64"))]
    let (sum, sumsq) = sums_scalar(samples);
    // min/max/clipping: passada inteira simples sobre o bloco.
    let (mut min, mut max) = (i32::MAX, i32::MIN);
    let mut clipped = 0usize;
    for &x in samples {
        let v = x as i32;
        if v < min { min = v; }
        if v > max { max = v; }
        if v.abs() >= CLIPPING_THRESHOLD { clipped += 1; }
    }
    let mean = sum / n;
    let rms = (sumsq / n - mean * mean).max(0.0).sqrt();
    // flatline: sem variação alguma (sinal morto / cabo desconectado)
    let flatline = max == min;
    // Esboço espectral + ruído de linha: sobre no máx. 8192 amostras espaçadas
    // por igual em blocos grandes (zone map é resumo heurístico do bloco;
    // RMS/clipping acima usam o bloco inteiro). A taxa efetiva cai pelo stride,
    // preservando a duração e as frequências.
    const SKETCH_MAX: usize = 8192;
    let stride = (samples.len() / SKETCH_MAX).max(1);
    let sketch: Vec<f32> = samples.iter().step_by(stride).map(|&x| x as f32).collect();
    let sketch_rate = sample_rate_hz / stride as f64;
    ChannelStats {
        rms,
        peak_to_peak: max - min,
        clipping_ratio: clipped as f64 / n,
        flatline,
        line_noise_50_hz: goertzel_power_ratio(&sketch, sketch_rate, 50.0),
        line_noise_60_hz: goertzel_power_ratio(&sketch, sketch_rate, 60.0),
        bandpower: bandpower_bands(&sketch, sketch_rate),
    }
}

/// Potência do DFT em `freq_hz` normalizada pela energia total (Goertzel direto, O(n)).
pub fn goertzel_power_ratio(samples: &[f32], sample_rate_hz: f64, freq_hz: f64) -> f64 {
    if samples.is_empty() || freq_hz >= sample_rate_hz / 2.0 {
        return 0.0;
    }
    let mean = samples.iter().sum::<f32>() / samples.len() as f32;
    let mut energy = 0.0f64;
    // Goertzel por recorrência: O(n), zero trig por amostra (ADR-0008).
    let coeff = 2.0 * (2.0 * std::f64::consts::PI * freq_hz / sample_rate_hz).cos();
    let (mut s_prev, mut s_prev2) = (0.0f64, 0.0f64);
    for &x in samples {
        let v = (x - mean) as f64;
        energy += v * v;
        let s = v + coeff * s_prev - s_prev2;
        s_prev2 = s_prev;
        s_prev = s;
    }
    if energy <= 0.0 {
        return 0.0;
    }
    let power = s_prev * s_prev + s_prev2 * s_prev2 - coeff * s_prev * s_prev2;
    power / (energy * samples.len() as f64)
}

/// Esboço de 5 bandas via FFT (Hann, zero-pad à próxima potência de 2).
/// Retorna potência (magnitude² somada nos bins da banda), escala em unidades².
pub fn bandpower_bands(samples: &[f32], sample_rate_hz: f64) -> [f64; 5] {
    let (power, fft_size) = power_spectrum(samples);
    let df = sample_rate_hz / fft_size as f64;
    let mut out = [0.0; 5];
    for (b, &(lo, hi)) in BANDS_HZ.iter().enumerate() {
        let lo_bin = (lo / df).ceil() as usize;
        let hi_bin = ((hi / df).floor() as usize).min(power.len() - 1);
        if lo_bin <= hi_bin {
            out[b] = power[lo_bin..=hi_bin].iter().sum();
        }
    }
    out
}

/// Potência integrada numa faixa arbitrary (equivale a `BANDPOWER(ch, lo, hi)`).
pub fn bandpower(samples: &[f32], sample_rate_hz: f64, lo_hz: f64, hi_hz: f64) -> f64 {
    let (power, fft_size) = power_spectrum(samples);
    let df = sample_rate_hz / fft_size as f64;
    let lo_bin = (lo_hz / df).ceil() as usize;
    let hi_bin = ((hi_hz / df).floor() as usize).min(power.len().saturating_sub(1));
    if lo_bin > hi_bin || power.is_empty() {
        return 0.0;
    }
    power[lo_bin..=hi_bin].iter().sum()
}

/// Espectro de potência (bins 0..N/2) de FFT radix-2 com janela de Hann.
/// Retorna `(potência por bin, tamanho do FFT)` — `df = sr / fft_size`.
fn power_spectrum(samples: &[f32]) -> (Vec<f64>, usize) {
    let n = samples.len();
    if n == 0 {
        return (vec![0.0], 1);
    }
    let mut size = 1usize;
    while size < n {
        size <<= 1;
    }
    let mean = samples.iter().sum::<f32>() / n as f32;
    let mut re = vec![0.0f64; size];
    let mut im = vec![0.0f64; size];
    for (i, &x) in samples.iter().enumerate() {
        let hann = 0.5 - 0.5 * (2.0 * std::f64::consts::PI * i as f64 / n as f64).cos();
        re[i] = ((x - mean) * hann as f32) as f64;
    }
    fft_radix2(&mut re, &mut im);
    let half = size / 2 + 1;
    ((0..half).map(|k| (re[k] * re[k] + im[k] * im[k]) / (n as f64 * n as f64)).collect(), size)
}

fn fft_radix2(re: &mut [f64], im: &mut [f64]) {
    let n = re.len();
    // bit-reversal
    let mut j = 0usize;
    for i in 1..n {
        let mut bit = n >> 1;
        while j & bit != 0 {
            j ^= bit;
            bit >>= 1;
        }
        j ^= bit;
        if i < j {
            re.swap(i, j);
            im.swap(i, j);
        }
    }
    let mut len = 2;
    while len <= n {
        let ang = -2.0 * std::f64::consts::PI / len as f64;
        let (wlen_re, wlen_im) = (ang.cos(), ang.sin());
        let mut i = 0;
        while i < n {
            let (mut w_re, mut w_im) = (1.0f64, 0.0f64);
            for k in 0..len / 2 {
                let u_re = re[i + k];
                let u_im = im[i + k];
                let v_re = re[i + k + len / 2] * w_re - im[i + k + len / 2] * w_im;
                let v_im = re[i + k + len / 2] * w_im + im[i + k + len / 2] * w_re;
                re[i + k] = u_re + v_re;
                im[i + k] = u_im + v_im;
                re[i + k + len / 2] = u_re - v_re;
                im[i + k + len / 2] = u_im - v_im;
                let next_re = w_re * wlen_re - w_im * wlen_im;
                w_im = w_re * wlen_im + w_im * wlen_re;
                w_re = next_re;
            }
            i += len;
        }
        len <<= 1;
    }
}

/// Re-referenciamento CAR (Common Average Reference).
///
/// `data` channel-major i16 → saída channel-major f32, onde cada amostra tem a
/// média dos canais **não excluídos** subtraída. Canais excluídos (ex.: EOG)
/// participam como sinal re-referenciado, mas não entram na média.
/// `exclude[i] = true` ⇒ canal `i` fora da média.
pub fn re_reference_car(
    data: &[i16],
    n_channels: usize,
    n_samples: usize,
    exclude: &[bool],
) -> Vec<f32> {
    assert_eq!(data.len(), n_channels * n_samples, "dimensões CAR");
    assert_eq!(exclude.len(), n_channels, "exclude deve ter n_channels");
    let included: Vec<usize> = (0..n_channels).filter(|&c| !exclude[c]).collect();
    if included.is_empty() {
        return data.iter().map(|&x| x as f32).collect();
    }
    let inv = 1.0 / included.len() as f32;
    let mut out = vec![0.0f32; data.len()];
    for s in 0..n_samples {
        let mut sum = 0.0f32;
        for &c in &included {
            sum += data[c * n_samples + s] as f32;
        }
        let mean = sum * inv;
        for c in 0..n_channels {
            out[c * n_samples + s] = data[c * n_samples + s] as f32 - mean;
        }
    }
    out
}

/// Índices de início das janelas de `SIGNAL_WINDOWS(duração, passo)` sobre
/// `n_samples` amostras/canal. Janelas são `[start, start+duration)` completas.
pub fn signal_window_starts(n_samples: usize, duration: usize, step: usize) -> Vec<usize> {
    if duration == 0 || step == 0 || n_samples < duration {
        return Vec::new();
    }
    (0..=n_samples - duration).step_by(step).collect()
}

/// Índices da amostra-fonte mais próxima de cada instante-alvo.
/// Ambos devem estar ordenados. Fora do intervalo-fonte, fixa nas extremidades
/// (o chamador decide truncar ao overlap; ver `align_sessions` no serviço).
/// Empate de distância → amostra anterior. O(n+m), dois ponteiros.
pub fn nearest_indices(source_ts: &[i64], target_ts: &[i64]) -> Vec<usize> {
    if source_ts.is_empty() {
        return vec![0; target_ts.len()];
    }
    let mut out = Vec::with_capacity(target_ts.len());
    let mut j = 0usize;
    for &t in target_ts {
        while j + 1 < source_ts.len() && source_ts[j + 1] <= t {
            j += 1;
        }
        // candidatos: j (≤ t) e j+1 (> t)
        let idx = if j + 1 < source_ts.len() {
            let d_prev = (t - source_ts[j]).abs();
            let d_next = (source_ts[j + 1] - t).abs();
            if d_next < d_prev { j + 1 } else { j }
        } else {
            j
        };
        out.push(idx);
    }
    out
}

/// Alinha um sinal channel-major (timestamps por amostra) a uma grade-alvo
/// por vizinho mais próximo no tempo. Base de `ALIGN_NEAREST(stream, rate)`.
pub fn align_nearest_timestamps(
    data: &[i16],
    n_channels: usize,
    source_ts: &[i64],
    target_ts: &[i64],
) -> Vec<i16> {
    let n_src = source_ts.len();
    assert_eq!(data.len(), n_channels * n_src, "dimensões do alinhamento");
    let idx = nearest_indices(source_ts, target_ts);
    let mut out = Vec::with_capacity(n_channels * target_ts.len());
    for c in 0..n_channels {
        let base = c * n_src;
        for &i in &idx {
            out.push(data[base + i]);
        }
    }
    out
}

/// Reamostragem por vizinho mais próximo entre taxas (caso particular do
/// alinhamento temporal, grades a partir de t=0).
pub fn resample_nearest_rate(
    data: &[i16],
    n_channels: usize,
    n_samples: usize,
    src_rate: f64,
    dst_rate: f64,
) -> (Vec<i16>, usize) {
    assert_eq!(data.len(), n_channels * n_samples);
    if dst_rate <= 0.0 || src_rate <= 0.0 || n_samples == 0 {
        return (Vec::new(), 0);
    }
    let n_out = (((n_samples - 1) as f64 * dst_rate / src_rate).floor() as usize) + 1;
    let src_ts: Vec<i64> = (0..n_samples).map(|i| (i as f64 * 1e9 / src_rate) as i64).collect();
    let dst_ts: Vec<i64> = (0..n_out).map(|i| (i as f64 * 1e9 / dst_rate) as i64).collect();
    (align_nearest_timestamps(data, n_channels, &src_ts, &dst_ts), n_out)
}

/// Gera um sinal sintético determinístico (senos + ruído xorshift) para
/// testes/benchmarks. Canal `c` tem seno base em `base_hz + c % 20` Hz.
pub fn synthetic_channel(
    n_samples: usize,
    sample_rate_hz: f64,
    channel: usize,
    amplitude: f64,
    seed: u64,
) -> Vec<i16> {
    let freq = 8.0 + (channel % 16) as f64; // 8..23 Hz (alfa/beta)
    let mut state = seed ^ (channel as u64).wrapping_mul(0x9E3779B97F4A7C15) | 1;
    let mut next_noise = move || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        (state % 200) as i64 - 100 // ruído uniforme ±100
    };
    // Osciladores por recorrência (rotação no círculo unitário): zero trig/amostra.
    let step = 2.0 * std::f64::consts::PI * freq / sample_rate_hz;
    let step50 = 2.0 * std::f64::consts::PI * 50.0 / sample_rate_hz;
    let (cs, sn) = (step.cos(), step.sin());
    let (cs50, sn50) = (step50.cos(), step50.sin());
    let (mut c1, mut s1) = (1.0f64, 0.0f64);
    let (mut c2, mut s2) = (1.0f64, 0.0f64);
    (0..n_samples)
        .map(|_| {
            let v = amplitude * s1 + amplitude * 0.3 * s2 + next_noise() as f64;
            let (nc1, ns1) = (c1 * cs - s1 * sn, s1 * cs + c1 * sn);
            c1 = nc1; s1 = ns1;
            let (nc2, ns2) = (c2 * cs50 - s2 * sn50, s2 * cs50 + c2 * sn50);
            c2 = nc2; s2 = ns2;
            v.round().clamp(i16::MIN as f64, i16::MAX as f64) as i16
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn car_remove_ruido_comum() {
        // 3 canais, ruído comum +1000 em tudo: CAR deve zerar a média por amostra
        let data = vec![1000i16, 1000, 1000, 1010, 990, 1000, 1200, 800, 1000];
        // channel-major: ch0=[1000,1010,1200] ch1=[1000,990,800] ch2=[1000,1000,1000]
        let out = re_reference_car(&data, 3, 3, &[false, false, false]);
        for s in 0..3 {
            let mean = (out[s] + out[3 + s] + out[6 + s]) / 3.0;
            assert!(mean.abs() < 1e-4, "média pós-CAR={mean}");
        }
    }

    #[test]
    fn car_respeita_exclude_eog() {
        // canal 2 = EOG com artefato enorme; excluído, média não deve vazar
        let data = vec![100i16, 100, 100, 100, 100, 100, 30000, 30000, 30000];
        let out = re_reference_car(&data, 3, 3, &[false, false, true]);
        assert_eq!(out[0], 0.0);
        assert!(out[6] > 29000.0);
    }

    #[test]
    fn bandpower_detecta_alfa() {
        let sr = 250.0;
        let sig = synthetic_channel(2000, sr, 2, 5000.0, 42); // 10 Hz
        let f: Vec<f32> = sig.iter().map(|&x| x as f32).collect();
        let alpha = bandpower(&f, sr, 8.0, 13.0);
        let delta = bandpower(&f, sr, 1.0, 4.0);
        assert!(alpha > delta * 10.0, "alpha={alpha} delta={delta}");
        let bands = bandpower_bands(&f, sr);
        assert!(bands[2] > bands[0] * 10.0);
    }

    #[test]
    fn stats_detecta_flatline_e_clipping() {
        let flat = channel_stats(&[7i16; 100], 250.0);
        assert!(flat.flatline);
        let mut clip = vec![0i16; 100];
        clip[0] = 32767;
        let s = channel_stats(&clip, 250.0);
        assert!((s.clipping_ratio - 0.01).abs() < 1e-9);
    }

    #[test]
    fn align_nearest_taxa_e_tempo() {
        // 1000 Hz → 250 Hz: pega 0,4,8,...
        let data: Vec<i16> = (0..1000).collect();
        let (out, n) = resample_nearest_rate(&data, 1, 1000, 1000.0, 250.0);
        assert_eq!(n, 250);
        assert_eq!(&out[..4], &[0, 4, 8, 12]);
        // fonte com offset +3ms, grade alvo a cada 10ms começando em 0:
        // instante 0 → fonte em -3ms não existe (clamp 0); 10ms → fonte 13ms? |10-13|=3 < |10-3|=7 → idx 1 (13ms)
        let src_ts = vec![3, 13, 23];
        let tgt = vec![0, 10, 20];
        assert_eq!(nearest_indices(&src_ts, &tgt), vec![0, 1, 2]); // 20ms: |20-23|=3 < |20-13|=7
        // empate → anterior
        assert_eq!(nearest_indices(&[0, 10], &[5]), vec![0]);
    }

    #[test]
    fn janelas_deslizantes() {
        assert_eq!(signal_window_starts(1000, 400, 100).len(), 7);
        assert!(signal_window_starts(100, 400, 100).is_empty());
    }
}
