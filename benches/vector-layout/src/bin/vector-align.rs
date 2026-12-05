//! vector-align: the alignment spike of ADR-0051.
//!
//! Does the byte offset at which a vector starts change the cost of a
//! distance computation over it? The kernels read `f32`s from byte slices the
//! way hannoy's do: through unaligned loads, 16 lanes at a time, so the
//! compiler emits SIMD loads that make no alignment assumption (on aarch64
//! `ldr q`/`ldp q`, on x86-64 `vmovups`). A fourth kernel works on `&[f32]`, the
//! zero-copy view an aligned value would allow.
//!
//! Offsets, from a 64-byte-aligned base:
//!
//! - 0: aligned to a cache line, what Qdrant's chunks and an aligned
//!   record give;
//! - 4: aligned to `f32` only, enough for a zero-copy `&[f32]` view;
//! - 5: hannoy's layout today, a 1-byte tag and a 4-byte header before the
//!   vector.
//!
//! Two cache states:
//!
//! - `hot`: the same two vectors over and over, both in L1;
//! - `cold`: one hot query vector against records picked at random from an
//!   arena much larger than the last-level cache, each record's vector at the
//!   same offset from a 64-byte boundary.
//!
//! ```text
//! vector-align [--arena-mib M] [--rounds R] [--out FILE]
//! ```
//!
//! Every variant of a group is measured once per round, in turn, so drift
//! (CPU frequency, a move between core types) affects all of them alike; the
//! order rotates from round to round, so no variant always runs first.
//! Prints one JSON line per variant: the minimum and the median over the
//! rounds of the nanoseconds per distance, and every round's sample.

use std::hint::black_box;
use std::time::Instant;

const LANES: usize = 16;

/// Dot product of two vectors stored as native-endian `f32` bytes, with no
/// alignment assumed.
fn dot_bytes(a: &[u8], b: &[u8]) -> f32 {
    let mut acc = [0f32; LANES];
    let (ca, cb) = (a.chunks_exact(4 * LANES), b.chunks_exact(4 * LANES));
    let (ra, rb) = (ca.remainder(), cb.remainder());
    for (x, y) in ca.zip(cb) {
        for l in 0..LANES {
            let xi = f32::from_ne_bytes(x[4 * l..4 * l + 4].try_into().unwrap());
            let yi = f32::from_ne_bytes(y[4 * l..4 * l + 4].try_into().unwrap());
            acc[l] += xi * yi;
        }
    }
    let mut sum: f32 = acc.iter().sum();
    for (x, y) in ra.chunks_exact(4).zip(rb.chunks_exact(4)) {
        sum +=
            f32::from_ne_bytes(x.try_into().unwrap()) * f32::from_ne_bytes(y.try_into().unwrap());
    }
    sum
}

/// Squared Euclidean distance over `f32` bytes, no alignment assumed.
fn l2_bytes(a: &[u8], b: &[u8]) -> f32 {
    let mut acc = [0f32; LANES];
    let (ca, cb) = (a.chunks_exact(4 * LANES), b.chunks_exact(4 * LANES));
    let (ra, rb) = (ca.remainder(), cb.remainder());
    for (x, y) in ca.zip(cb) {
        for l in 0..LANES {
            let xi = f32::from_ne_bytes(x[4 * l..4 * l + 4].try_into().unwrap());
            let yi = f32::from_ne_bytes(y[4 * l..4 * l + 4].try_into().unwrap());
            let d = xi - yi;
            acc[l] += d * d;
        }
    }
    let mut sum: f32 = acc.iter().sum();
    for (x, y) in ra.chunks_exact(4).zip(rb.chunks_exact(4)) {
        let d =
            f32::from_ne_bytes(x.try_into().unwrap()) - f32::from_ne_bytes(y.try_into().unwrap());
        sum += d * d;
    }
    sum
}

/// Dot product over typed `f32` slices: the zero-copy view of an aligned
/// value.
fn dot_f32(a: &[f32], b: &[f32]) -> f32 {
    let mut acc = [0f32; LANES];
    let (ca, cb) = (a.chunks_exact(LANES), b.chunks_exact(LANES));
    let (ra, rb) = (ca.remainder(), cb.remainder());
    for (x, y) in ca.zip(cb) {
        for l in 0..LANES {
            acc[l] += x[l] * y[l];
        }
    }
    let mut sum: f32 = acc.iter().sum();
    for (x, y) in ra.iter().zip(rb) {
        sum += x * y;
    }
    sum
}

/// SplitMix64.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn below(&mut self, n: u64) -> u64 {
        ((u128::from(self.next()) * u128::from(n)) >> 64) as u64
    }
}

/// A byte buffer and the index of its first 64-byte-aligned byte.
struct Aligned {
    buf: Vec<u8>,
    base: usize,
}

impl Aligned {
    /// `len` bytes of small finite floats, so no kernel meets NaN, infinity
    /// or a subnormal, starting `shift` bytes after a 64-byte boundary. A
    /// kernel reading at offset `shift + 4k` reads whole floats; one reading
    /// at another offset would read shifted bit patterns, which are often
    /// subnormal and slow on x86. Each offset therefore gets its own buffer,
    /// filled from the same seed.
    fn new(len: usize, seed: u64, shift: usize) -> Aligned {
        let mut rng = Rng(seed);
        let mut buf = Vec::with_capacity(len + 256);
        let base = (64 - buf.as_ptr() as usize % 64) % 64;
        buf.resize(base + shift, 0);
        while buf.len() < base + len + 64 {
            let f = (rng.next() % 2001) as f32 / 1000.0 - 1.0;
            buf.extend_from_slice(&f.to_ne_bytes());
        }
        assert_eq!(
            buf.as_ptr() as usize % 64,
            (64 - base) % 64,
            "no reallocation"
        );
        Aligned { buf, base }
    }

    fn at(&self, off: usize, len: usize) -> &[u8] {
        &self.buf[self.base + off..self.base + off + len]
    }
}

const OFFSETS: [usize; 3] = [0, 4, 5];

/// Measure every variant once per round, in turn, after one unrecorded
/// warm-up round, so slow drift (frequency, core migration) spreads over all
/// variants alike instead of landing on whichever ran first. Round `r` starts
/// at variant `r mod n`, so no variant keeps the same position within a
/// round. Returns the samples of each variant, in round order.
fn interleaved<V>(
    rounds: usize,
    variants: &[V],
    mut measure: impl FnMut(&V) -> f64,
) -> Vec<Vec<f64>> {
    let mut samples = vec![Vec::with_capacity(rounds); variants.len()];
    for round in 0..=rounds {
        for j in 0..variants.len() {
            let i = (round + j) % variants.len();
            let ns = measure(&variants[i]);
            if round > 0 {
                samples[i].push(ns);
            }
        }
    }
    samples
}

fn sorted(v: &[f64]) -> Vec<f64> {
    let mut v = v.to_vec();
    v.sort_by(|a, b| a.partial_cmp(b).unwrap());
    v
}

#[derive(Clone, Copy)]
enum Kernel {
    Dot,
    L2,
    DotF32,
}

impl Kernel {
    fn name(self) -> &'static str {
        match self {
            Kernel::Dot => "dot",
            Kernel::L2 => "l2",
            Kernel::DotF32 => "dot_f32",
        }
    }
}

/// The floats of `bytes` in a `Vec<f32>`, and the index at which a copy
/// starting on a 64-byte boundary begins.
fn typed_copy(bytes: &[u8]) -> (Vec<f32>, usize) {
    let n = bytes.len() / 4;
    let mut v = vec![0f32; n + 16];
    let skip = (64 - v.as_ptr() as usize % 64) % 64 / 4;
    for (d, c) in v[skip..skip + n].iter_mut().zip(bytes.chunks_exact(4)) {
        *d = f32::from_ne_bytes(c.try_into().unwrap());
    }
    assert_eq!(v[skip..].as_ptr() as usize % 64, 0, "typed copy aligned");
    (v, skip)
}

fn run(k: Kernel, a: &[u8], b: &[u8]) -> f32 {
    match k {
        Kernel::Dot => dot_bytes(a, b),
        Kernel::L2 => l2_bytes(a, b),
        // The typed kernel runs on `&[f32]` slices, not on bytes.
        Kernel::DotF32 => unreachable!("dot_f32 runs on typed slices"),
    }
}

fn main() {
    let mut arena_mib = 1024usize;
    let mut rounds = 15usize;
    let mut out: Option<String> = None;
    let mut it = std::env::args().skip(1);
    while let Some(flag) = it.next() {
        let v = it.next().expect("flag value");
        match flag.as_str() {
            "--arena-mib" => arena_mib = v.parse().expect("number"),
            "--rounds" => rounds = v.parse().expect("number"),
            "--out" => out = Some(v),
            _ => panic!("unknown flag {flag}"),
        }
    }
    let arch = std::env::consts::ARCH;
    let mut lines = Vec::new();
    let mut rng = Rng(0x5eed);

    for dims in [768usize, 1536] {
        let len = 4 * dims;
        // Hot: two vectors in L1, at the same offset from a 64-byte boundary.
        let seed = rng.next();
        let hot: Vec<Aligned> = OFFSETS
            .iter()
            .map(|&o| Aligned::new(2 * (len + 128), seed, o))
            .collect();
        let iters = 400_000_000 / len;
        // The typed kernel reads the same floats as the offset-0 byte
        // kernel, from `f32` slices that also start on a 64-byte boundary.
        let (a32_buf, a_skip) = typed_copy(hot[0].at(0, len));
        let (b32_buf, b_skip) = typed_copy(hot[0].at(len + 128, len));
        let a32 = &a32_buf[a_skip..a_skip + dims];
        let b32 = &b32_buf[b_skip..b_skip + dims];
        let want = run(Kernel::Dot, hot[0].at(0, len), hot[0].at(len + 128, len));
        let got = dot_f32(a32, b32);
        assert!(
            (got - want).abs() <= 1e-4 * want.abs().max(1.0),
            "typed dot {got} differs from byte dot {want}"
        );
        // Every offset holds the same floats, so every kernel must return the
        // same result at every offset.
        for k in [Kernel::Dot, Kernel::L2] {
            let r: Vec<f32> = OFFSETS
                .iter()
                .zip(&hot)
                .map(|(&o, h)| run(k, h.at(o, len), h.at(len + 128 + o, len)))
                .collect();
            assert!(
                r.iter().all(|x| x.is_normal() && *x == r[0]),
                "{} differs by offset: {r:?}",
                k.name()
            );
        }
        let mut hot_variants: Vec<(Kernel, usize)> = Vec::new();
        for k in [Kernel::Dot, Kernel::L2] {
            for off in OFFSETS {
                hot_variants.push((k, off));
            }
        }
        hot_variants.push((Kernel::DotF32, 0));
        let hot_samples = interleaved(rounds, &hot_variants, |&(k, off)| {
            let t = Instant::now();
            let mut s = 0f32;
            match k {
                Kernel::DotF32 => {
                    for _ in 0..iters {
                        s += dot_f32(black_box(a32), black_box(b32));
                    }
                }
                _ => {
                    let h = &hot[OFFSETS.iter().position(|&o| o == off).unwrap()];
                    let a = h.at(black_box(off), len);
                    let b = h.at(black_box(len + 128 + off), len);
                    for _ in 0..iters {
                        s += run(k, black_box(a), black_box(b));
                    }
                }
            }
            black_box(s);
            t.elapsed().as_nanos() as f64 / iters as f64
        });
        for (&(k, off), samples) in hot_variants.iter().zip(hot_samples) {
            lines.push(line(arch, "hot", k.name(), dims, off, &samples));
        }

        // Cold: random records from an arena far larger than the caches.
        // Every record starts on a 64-byte boundary plus `off`.
        let stride = (len + 64).next_multiple_of(64);
        let n = (arena_mib << 20) / stride;
        let seed = rng.next();
        let arenas: Vec<Aligned> = OFFSETS
            .iter()
            .map(|&o| Aligned::new(n * stride + 64, seed, o))
            .collect();
        let query = Aligned::new(len + 64, rng.next(), 0);
        let picks: Vec<usize> = (0..1_000_000usize.min(n * 4))
            .map(|_| rng.below(n as u64) as usize)
            .collect();
        let mut cold_variants: Vec<(Kernel, usize)> = Vec::new();
        for k in [Kernel::Dot, Kernel::L2] {
            for off in OFFSETS {
                cold_variants.push((k, off));
            }
        }
        let q = query.at(0, len);
        let cold_samples = interleaved(rounds, &cold_variants, |&(k, off)| {
            let arena = &arenas[OFFSETS.iter().position(|&o| o == off).unwrap()];
            let t = Instant::now();
            let mut s = 0f32;
            for &p in &picks {
                let r = arena.at(black_box(p * stride + off), len);
                s += run(k, q, r);
            }
            black_box(s);
            t.elapsed().as_nanos() as f64 / picks.len() as f64
        });
        for (&(k, off), samples) in cold_variants.iter().zip(cold_samples) {
            lines.push(line(arch, "cold", k.name(), dims, off, &samples));
        }
    }

    for l in &lines {
        println!("{l}");
    }
    if let Some(path) = out {
        use std::io::Write as _;
        let mut f = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .expect("open --out");
        for l in &lines {
            writeln!(f, "{l}").expect("write --out");
        }
    }
}

fn line(
    arch: &str,
    cache: &str,
    kernel: &str,
    dims: usize,
    offset: usize,
    samples: &[f64],
) -> String {
    let s = sorted(samples);
    let (min, med) = (s[0], s[s.len() / 2]);
    let raw: Vec<String> = samples.iter().map(|ns| format!("{ns:.2}")).collect();
    format!(
        "{{\"arch\":\"{arch}\",\"cache\":\"{cache}\",\"kernel\":\"{kernel}\",\"dims\":{dims},\
         \"offset\":{offset},\"ns_min\":{min:.2},\"ns_median\":{med:.2},\"rounds\":{},\
         \"samples\":[{}]}}",
        s.len(),
        raw.join(",")
    )
}
