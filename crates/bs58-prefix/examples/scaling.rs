//! Time `first_bytes` on random base58 strings: `cargo run --release --example scaling`.
use std::time::Instant;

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

fn time(s: &str, prefix: usize, n: usize) -> f64 {
    let reps = 20;
    // Not timed: the first call at a precision builds its power table.
    bs58_prefix::first_bytes(&s[..prefix], s.len(), n).unwrap();
    let start = Instant::now();
    for _ in 0..reps {
        let got = bs58_prefix::first_bytes(&s[..prefix], s.len(), n).unwrap();
        assert!(got.is_some());
    }
    start.elapsed().as_secs_f64() * 1e6 / reps as f64
}

fn main() {
    println!("{:>10} {:>6} {:>14} {:>14}", "M", "n", "whole, us", "2n symbols, us");
    for m in [1_000usize, 10_000, 100_000, 1_000_000, 10_000_000] {
        let s = random_string(m, 42);
        println!("{m:>10} {:>6} {:>14.1} {:>14.1}", 32, time(&s, m, 32), time(&s, 64, 32));
    }
    let s = random_string(10_000_000, 7);
    for n in [32usize, 64, 128, 256, 512, 1024, 2048, 4096] {
        println!(
            "{:>10} {n:>6} {:>14.1} {:>14.1}",
            s.len(),
            time(&s, s.len(), n),
            time(&s, 2 * n, n)
        );
    }
}
