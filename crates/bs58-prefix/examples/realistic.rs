//! Time the entry points at instruction-data sizes:
//! `cargo run --release --example realistic`.
use std::{hint::black_box, time::Instant};

const ALPHABET: &[u8; 58] = b"123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz";

fn random_string(len: usize, seed: u64) -> String {
    let mut x = seed;
    let mut s = String::with_capacity(len);
    s.push('z');
    while s.len() < len {
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        s.push(ALPHABET[(x.wrapping_mul(0x2545_F491_4F6C_DD1D) >> 33) as usize % 58] as char);
    }
    s
}

/// Best-of-9 mean time of `f` over all `strings`, in microseconds per call.
fn time(strings: &[String], f: impl Fn(&str) -> Option<Vec<u8>>) -> f64 {
    let mut best = f64::MAX;
    for _ in 0..9 {
        let start = Instant::now();
        for _ in 0..20 {
            for s in strings {
                assert!(black_box(f(black_box(s))).is_some());
            }
        }
        best = best.min(start.elapsed().as_secs_f64() * 1e6 / (20 * strings.len()) as f64);
    }
    best
}

fn main() {
    println!(
        "{:>7} {:>4} {:>12} {:>12} {:>12}",
        "symbols", "n", "whole, us", "prefix, us", "lazy, us"
    );
    for len in [700usize, 5600] {
        let strings: Vec<String> = (0..50).map(|i| random_string(len, 1000 + i)).collect();
        for n in [8usize, 32, 64] {
            let whole = time(&strings, |s| bs58_prefix::first_bytes(s, s.len(), n).unwrap());
            let prefix = time(&strings, |s| {
                bs58_prefix::first_bytes(&s[..2 * n + 8], s.len(), n).unwrap()
            });
            let lazy = time(&strings, |s| bs58_prefix::first_bytes_lazy(s, s.len(), n).unwrap());
            println!("{len:>7} {n:>4} {whole:>12.2} {prefix:>12.2} {lazy:>12.2}");
        }
    }
}
