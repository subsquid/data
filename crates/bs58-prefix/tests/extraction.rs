use bs58_prefix::{decoded_len, first_bytes, first_bytes_lazy, symbols_needed, Error};

const ALPHABET: &[u8; 58] = b"123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz";

fn decode(s: &str) -> Vec<u8> {
    bs58::decode(s).into_vec().unwrap()
}

fn encode(b: &[u8]) -> String {
    bs58::encode(b).into_string()
}

/// xorshift64*: deterministic, dependency-free randomness.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }
    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }
    fn bytes(&mut self, len: usize) -> Vec<u8> {
        (0..len).map(|_| self.next() as u8).collect()
    }
}

/// The two extreme completions of a prefix: padded with the lowest and with
/// the highest symbol.
fn extremes(prefix: &str, total_len: usize) -> (Vec<u8>, Vec<u8>) {
    let k = total_len - prefix.len();
    (
        decode(&format!("{prefix}{}", "1".repeat(k))),
        decode(&format!("{prefix}{}", "z".repeat(k)))
    )
}

/// `None` must be justified by two real strings that disagree.
fn assert_undetermined(prefix: &str, total_len: usize, n: usize) {
    let (a, b) = extremes(prefix, total_len);
    assert!(
        a.len() < n || b.len() < n || a[..n] != b[..n],
        "None for {prefix:?}/{total_len}/{n}, but the extreme completions agree"
    );
}

// ---------------------------------------------------------------------------
// Exhaustive comparison against brute force
// ---------------------------------------------------------------------------

/// For every total length up to 3, every prefix and every `n`, compare with
/// the definition: decode all completions and see whether they agree.
#[test]
fn exhaustive_small_lengths_match_brute_force() {
    for total_len in 0..=3usize {
        let count = 58usize.pow(total_len as u32);
        let strings: Vec<String> = (0..count)
            .map(|mut i| {
                let mut s = vec![0u8; total_len];
                for c in s.iter_mut().rev() {
                    *c = ALPHABET[i % 58];
                    i /= 58;
                }
                String::from_utf8(s).unwrap()
            })
            .collect();
        let decoded: Vec<Vec<u8>> = strings.iter().map(|s| decode(s)).collect();

        for m in 0..=total_len {
            let span = 58usize.pow((total_len - m) as u32);
            for p in 0..count / span {
                let prefix = &strings[p * span][..m];
                let group = &decoded[p * span..(p + 1) * span];

                let min_len = group.iter().map(Vec::len).min().unwrap();
                let max_len = group.iter().map(Vec::len).max().unwrap();
                let want_len = (min_len == max_len).then_some(min_len);
                assert_eq!(decoded_len(prefix, total_len), Ok(want_len), "{prefix:?}/{total_len}");

                for n in 0..=total_len + 1 {
                    let want = if n > max_len {
                        Err(Error::OutOfRange {
                            n,
                            max_decoded_len: max_len
                        })
                    } else if group.iter().all(|d| d.len() >= n && d[..n] == group[0][..n]) {
                        Ok(Some(group[0][..n].to_vec()))
                    } else {
                        Ok(None)
                    };
                    assert_eq!(first_bytes(prefix, total_len, n), want, "{prefix:?}/{total_len}/{n}");
                }
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Randomized comparison against the bs58 crate
// ---------------------------------------------------------------------------

fn check_string(data: &[u8], rng: &mut Rng) {
    let enc = encode(data);
    let total = enc.len();

    assert_eq!(first_bytes(&enc, total, data.len()).unwrap().as_deref(), Some(data));
    assert_eq!(decoded_len(&enc, total), Ok(Some(data.len())));
    assert_eq!(
        first_bytes(&enc, total, data.len() + 1),
        Err(Error::OutOfRange {
            n: data.len() + 1,
            max_decoded_len: data.len()
        })
    );

    let mut ns = vec![0, 1, data.len() / 2, data.len().saturating_sub(1), data.len()];
    ns.push(rng.below(data.len() + 1));
    ns.retain(|&n| n <= data.len());
    for n in ns {
        let m = symbols_needed(&enc, n).unwrap();
        // Sound and stable from `m` on.
        for len in [m, (m + 1).min(total), m + rng.below(total - m + 1), total] {
            assert_eq!(
                first_bytes(&enc[..len], total, n).unwrap().as_deref(),
                Some(&data[..n]),
                "data {data:02x?} n {n} prefix {len}"
            );
        }
        // Minimal, and every shorter prefix is ambiguous for a real reason.
        for len in [m.wrapping_sub(1), m / 2, 0] {
            if len < m {
                assert_eq!(first_bytes(&enc[..len], total, n), Ok(None));
                assert_undetermined(&enc[..len], total, n);
            }
        }
    }

    // The length, once determined, is right and stays determined.
    let mut seen = false;
    for len in 0..=total {
        match decoded_len(&enc[..len], total).unwrap() {
            Some(l) => {
                assert_eq!(l, data.len());
                seen = true;
            }
            None => {
                assert!(!seen, "length became undetermined again at prefix {len}");
                let (a, b) = extremes(&enc[..len], total);
                // The extremes bound the length only once the zero run is closed.
                if enc[..len].bytes().any(|c| c != b'1') {
                    assert_ne!(a.len(), b.len());
                }
            }
        }
    }
    assert!(seen);
}

#[test]
fn random_strings_match_bs58() {
    let mut rng = Rng(0x9E37_79B9_7F4A_7C15);
    for _ in 0..1500 {
        let zeros = if rng.below(3) == 0 { rng.below(5) } else { 0 };
        let len = rng.below(90);
        let mut data = vec![0u8; zeros];
        data.extend(rng.bytes(len));
        check_string(&data, &mut rng);
    }
}

/// Values sitting right at byte-carry and byte-length boundaries, where the
/// prefix determines the least.
#[test]
fn boundary_strings_match_bs58() {
    let mut rng = Rng(0xDEAD_BEEF_CAFE_F00D);
    for len in 1..=70usize {
        for zeros in [0, 1, 3] {
            let mut cases = vec![vec![0xff; len], vec![0x00; len]];
            let mut v = vec![0u8; len];
            v[0] = 1; // 256^(len-1): smallest value of this byte length
            cases.push(v.clone());
            *v.last_mut().unwrap() |= 1;
            cases.push(v);
            let mut v = vec![0xffu8; len];
            v[0] = 1; // just below a carry into the first byte
            cases.push(v);
            let mut v = vec![0u8; len];
            v[0] = 2; // just above it
            cases.push(v);
            if len > 4 {
                let mut v = rng.bytes(len);
                v[0] |= 1;
                v[3..].fill(0xff); // carry into the fourth byte
                cases.push(v.clone());
                v[3..].fill(0x00);
                cases.push(v);
            }
            for case in cases {
                let mut data = vec![0u8; zeros];
                data.extend(case);
                check_string(&data, &mut rng);
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Specific behaviours
// ---------------------------------------------------------------------------

/// `01 ff .. ff` and `02 00 .. 00` differ in the first byte, yet their
/// encodings differ only in the last symbol: no prefix shorter than the whole
/// string is enough.
#[test]
fn worst_case_needs_every_symbol() {
    for len in [2usize, 8, 32, 64, 200] {
        let mut a = vec![0xffu8; len];
        a[0] = 1;
        let mut b = vec![0u8; len];
        b[0] = 2;
        let (ea, eb) = (encode(&a), encode(&b));
        assert_eq!(ea.len(), eb.len());
        assert_eq!(ea[..ea.len() - 1], eb[..eb.len() - 1]);
        assert_eq!(symbols_needed(&ea, 1), Ok(ea.len()));
        assert_eq!(symbols_needed(&eb, 1), Ok(eb.len()));
        assert_eq!(first_bytes(&ea[..ea.len() - 1], ea.len(), 1), Ok(None));
    }
}

#[test]
fn typical_cost_is_about_1_37_symbols_per_byte() {
    let mut rng = Rng(42);
    for n in [4usize, 8, 16, 32] {
        let mut total = 0;
        let rounds = 300;
        for _ in 0..rounds {
            let mut data = rng.bytes(64);
            data[0] |= 1;
            let m = symbols_needed(&encode(&data), n).unwrap();
            let ideal = n as f64 * 256f64.log(58.0);
            assert!(
                m as f64 >= ideal - 1.0,
                "n {n}: {m} symbols is below the information bound"
            );
            total += m;
        }
        let mean = total as f64 / rounds as f64;
        let ideal = n as f64 * 256f64.log(58.0);
        assert!(mean < ideal + 2.0, "n {n}: mean {mean} vs ideal {ideal}");
    }
}

#[test]
fn leading_ones_are_zero_bytes() {
    // 32 ones: the Solana system program id, 32 zero bytes.
    let all = "1".repeat(32);
    assert_eq!(first_bytes(&all, 32, 32), Ok(Some(vec![0; 32])));
    assert_eq!(decoded_len(&all, 32), Ok(Some(32)));

    // Bytes inside the visible run are known whatever follows.
    assert_eq!(first_bytes("111", 40, 3), Ok(Some(vec![0; 3])));
    assert_eq!(first_bytes("111", 40, 2), Ok(Some(vec![0; 2])));
    // The byte after an unfinished run is not.
    assert_eq!(first_bytes("111", 40, 4), Ok(None));
    assert_eq!(decoded_len("111", 40), Ok(None));
    assert_eq!(
        first_bytes("111", 40, 41),
        Err(Error::OutOfRange {
            n: 41,
            max_decoded_len: 40
        })
    );

    // A closed run: zeros are certain, the rest follows the usual rule.
    let mut data = vec![0u8; 3];
    data.extend([0xab; 20]);
    let enc = encode(&data);
    assert!(enc.starts_with("111") && !enc.starts_with("1111"));
    let m = symbols_needed(&enc, 5).unwrap();
    assert!(m > 3 && m < enc.len());
    assert_eq!(first_bytes(&enc[..m], enc.len(), 5), Ok(Some(data[..5].to_vec())));
}

#[test]
fn one_unknown_symbol_after_ones_fixes_the_length_only() {
    assert_eq!(decoded_len("", 1), Ok(Some(1)));
    assert_eq!(decoded_len("11", 3), Ok(Some(3)));
    assert_eq!(first_bytes("11", 3, 3), Ok(None));
    assert_eq!(decoded_len("", 2), Ok(None));
}

#[test]
fn empty_inputs() {
    assert_eq!(first_bytes("", 0, 0), Ok(Some(vec![])));
    assert_eq!(decoded_len("", 0), Ok(Some(0)));
    assert_eq!(
        first_bytes("", 0, 1),
        Err(Error::OutOfRange {
            n: 1,
            max_decoded_len: 0
        })
    );
    assert_eq!(first_bytes("", 10, 0), Ok(Some(vec![])));
    assert_eq!(first_bytes("", 10, 1), Ok(None));
    assert_eq!(symbols_needed("", 0), Ok(0));
    assert_eq!(symbols_needed("abc", 0), Ok(0));
}

#[test]
fn first_symbol_can_decide_the_length() {
    // 256^64 is about 5.1 * 58^87, so among 88-symbol strings a first symbol
    // below `6` means 64 bytes, above it 65 bytes, and `6` itself is open.
    assert_eq!(decoded_len("5", 88), Ok(Some(64)));
    assert_eq!(decoded_len("7", 88), Ok(Some(65)));
    assert_eq!(decoded_len("6", 88), Ok(None));
    assert_eq!(first_bytes("6", 88, 1), Ok(None));
    assert_eq!(first_bytes("7", 88, 1), Ok(Some(vec![1])));
}

#[test]
fn errors() {
    assert_eq!(
        first_bytes("abcd", 3, 1),
        Err(Error::PrefixTooLong {
            prefix_len: 4,
            total_len: 3
        })
    );
    assert_eq!(
        decoded_len("abcd", 3),
        Err(Error::PrefixTooLong {
            prefix_len: 4,
            total_len: 3
        })
    );
    for (s, index, byte) in [
        ("ab0", 2, b'0'),
        ("O", 0, b'O'),
        ("aIb", 1, b'I'),
        ("l", 0, b'l'),
        ("a b", 1, b' ')
    ] {
        let want = Err(Error::InvalidSymbol { index, byte });
        assert_eq!(first_bytes(s, 10, 1), want);
        assert_eq!(decoded_len(s, 10).map(|_| None::<Vec<u8>>), want);
        assert_eq!(symbols_needed(s, 0).map(|_| None::<Vec<u8>>), want);
    }
    // Multi-byte UTF-8 is reported at its first byte and never sliced.
    assert_eq!(
        first_bytes("aé", 10, 1),
        Err(Error::InvalidSymbol { index: 1, byte: 0xc3 })
    );
    assert_eq!(
        symbols_needed("aéb", 1),
        Err(Error::InvalidSymbol { index: 1, byte: 0xc3 })
    );
    // Invalid symbols are reported even when the answer would not need them.
    assert_eq!(
        first_bytes("110", 10, 1),
        Err(Error::InvalidSymbol { index: 2, byte: b'0' })
    );

    let enc = encode(&[1, 2, 3]);
    assert_eq!(
        symbols_needed(&enc, 4),
        Err(Error::OutOfRange {
            n: 4,
            max_decoded_len: 3
        })
    );
    assert!(Error::OutOfRange {
        n: 4,
        max_decoded_len: 3
    }
    .to_string()
    .contains("at most 3"));
    assert!(Error::InvalidSymbol { index: 2, byte: b'0' }
        .to_string()
        .contains("index 2"));
    assert!(Error::PrefixTooLong {
        prefix_len: 4,
        total_len: 3
    }
    .to_string()
    .contains("4 symbols"));
}

/// A megabyte-scale total length costs no more than a short one.
#[test]
fn very_long_string() {
    let mut rng = Rng(77);
    let mut data = rng.bytes(20_000);
    data[0] |= 1;
    let enc = encode(&data);
    for n in [1usize, 32, 500] {
        assert_eq!(first_bytes(&enc, enc.len(), n), Ok(Some(data[..n].to_vec())));
        let m = symbols_needed(&enc, n).unwrap();
        assert!(m <= n * 1366 / 1000 + 5, "n {n}: {m}");
        assert_eq!(first_bytes(&enc[..m], enc.len(), n), Ok(Some(data[..n].to_vec())));
        assert_eq!(first_bytes(&enc[..m - 1], enc.len(), n), Ok(None));
        assert_undetermined(&enc[..m - 1], enc.len(), n);
    }
    assert_eq!(decoded_len(&enc[..3], enc.len()), Ok(Some(20_000)));
}

/// The worst case at a size where the attempts escalate before deciding.
#[test]
fn worst_case_long_string() {
    let mut a = vec![0xffu8; 3000];
    a[0] = 1;
    let mut b = vec![0u8; 3000];
    b[0] = 2;
    let (ea, eb) = (encode(&a), encode(&b));
    assert_eq!(symbols_needed(&ea, 1), Ok(ea.len()));
    assert_eq!(symbols_needed(&eb, 1), Ok(eb.len()));
    assert_eq!(first_bytes(&ea, ea.len(), 3000), Ok(Some(a)));
    assert_eq!(first_bytes(&eb, eb.len(), 3000), Ok(Some(b)));
}

/// A total length far beyond anything that fits in memory is fine as long as
/// the prefix is short: only the prefix and the length enter the arithmetic.
#[test]
fn astronomical_total_length() {
    let total = usize::MAX;
    let expect = total as f64 * 58f64.log(256.0);
    let mut determined = 0;
    for prefix in ["2", "5", "z", "zzzzzzzzzz", "4fJ9aQ", "11Z3"] {
        if let Some(len) = decoded_len(prefix, total).unwrap() {
            assert!((len as f64 - expect).abs() < 1e6, "{prefix}: {len}");
            determined += 1;
        }
        // Determined bytes never change as the prefix grows.
        let mut known: Option<Vec<u8>> = None;
        let full = format!("{prefix}abcdefghijkmnopqrstuvwxyz");
        for m in prefix.len()..=full.len() {
            let got = first_bytes(&full[..m], total, 3).unwrap();
            if let Some(k) = &known {
                assert_eq!(got.as_ref(), Some(k));
            }
            known = got.or(known);
        }
        assert!(known.is_some(), "{prefix}");
        // Absurd requests are answered, not attempted.
        assert_eq!(first_bytes(prefix, total, usize::MAX / 2).unwrap(), None);
        assert!(matches!(
            first_bytes(prefix, total, usize::MAX),
            Err(Error::OutOfRange { n: usize::MAX, .. })
        ));
    }
    assert!(determined >= 4);
}

#[test]
fn long_string() {
    let mut rng = Rng(7);
    let mut data = rng.bytes(6000);
    data[0] |= 1;
    let enc = encode(&data);
    let m = symbols_needed(&enc, 32).unwrap();
    assert!((43..=50).contains(&m), "{m}");
    assert_eq!(first_bytes(&enc[..m], enc.len(), 32), Ok(Some(data[..32].to_vec())));
    assert_eq!(decoded_len(&enc[..m], enc.len()), Ok(Some(6000)));
}

// ---------------------------------------------------------------------------
// first_bytes_lazy
// ---------------------------------------------------------------------------

/// On valid input the lazy entry point is `first_bytes`.
#[test]
fn lazy_agrees_on_valid_input() {
    let mut rng = Rng(0xA11C_E5ED);
    for round in 0..400 {
        let zeros = if round % 4 == 0 { rng.below(4) } else { 0 };
        let mut data = vec![0u8; zeros];
        let len = if round % 5 == 0 {
            500 + rng.below(2500)
        } else {
            rng.below(120)
        };
        data.extend(rng.bytes(len));
        let enc = encode(&data);
        for _ in 0..12 {
            let m = rng.below(enc.len() + 1);
            let n = rng.below(data.len() + 3);
            assert_eq!(
                first_bytes_lazy(&enc[..m], enc.len(), n),
                first_bytes(&enc[..m], enc.len(), n),
                "{enc} m {m} n {n}"
            );
        }
        for n in [0, 1, data.len() / 2, data.len(), data.len() + 1] {
            assert_eq!(first_bytes_lazy(&enc, enc.len(), n), first_bytes(&enc, enc.len(), n));
        }
    }
}

#[test]
fn lazy_ignores_symbols_it_does_not_read() {
    let mut rng = Rng(31337);
    let mut data = rng.bytes(3000);
    data[0] |= 1;
    let enc = encode(&data);
    let want = Some(data[..8].to_vec());

    // Garbage far beyond the symbols eight bytes depend on.
    for at in [200, enc.len() / 2, enc.len() - 1] {
        let mut bad = enc.clone().into_bytes();
        bad[at] = b'0';
        let bad = String::from_utf8(bad).unwrap();
        assert_eq!(
            first_bytes(&bad, bad.len(), 8),
            Err(Error::InvalidSymbol { index: at, byte: b'0' })
        );
        assert_eq!(first_bytes_lazy(&bad, bad.len(), 8), Ok(want.clone()));
    }
    // Multi-byte UTF-8 in the unread part is never sliced into.
    let tail = "é".repeat(50);
    let odd = format!("{}{tail}", &enc[..enc.len() - 100]);
    assert_eq!(odd.len(), enc.len());
    assert_eq!(first_bytes_lazy(&odd, odd.len(), 8), Ok(want));
}

#[test]
fn lazy_reports_symbols_it_does_read() {
    let mut rng = Rng(4242);
    let mut data = rng.bytes(3000);
    data[0] |= 1;
    let enc = encode(&data);
    for at in [0, 1, 5, 10] {
        let mut bad = enc.clone().into_bytes();
        bad[at] = b'l';
        let bad = String::from_utf8(bad).unwrap();
        assert_eq!(
            first_bytes_lazy(&bad, bad.len(), 8),
            Err(Error::InvalidSymbol { index: at, byte: b'l' })
        );
    }
    // The index counts from the start of the string, zero run included.
    let mut zeroed = vec![0u8; 3];
    zeroed.extend(&data);
    let mut bad = encode(&zeroed).into_bytes();
    bad[7] = b'I';
    let bad = String::from_utf8(bad).unwrap();
    assert_eq!(
        first_bytes_lazy(&bad, bad.len(), 8),
        Err(Error::InvalidSymbol { index: 7, byte: b'I' })
    );
    // Bytes inside the zero run need nothing past it.
    assert_eq!(first_bytes_lazy(&bad, bad.len(), 3), Ok(Some(vec![0; 3])));
    assert_eq!(first_bytes_lazy("11O", 10, 2), Ok(Some(vec![0; 2])));
    assert_eq!(
        first_bytes_lazy("11O", 10, 3),
        Err(Error::InvalidSymbol { index: 2, byte: b'O' })
    );
    assert_eq!(
        first_bytes_lazy("abcd", 3, 1),
        Err(Error::PrefixTooLong {
            prefix_len: 4,
            total_len: 3
        })
    );
    // A hard string makes it read everything, and then it does report.
    let mut hard = vec![0xffu8; 300];
    hard[0] = 1;
    let mut bad = encode(&hard).into_bytes();
    let last = bad.len() - 2;
    bad[last] = b'0';
    let bad = String::from_utf8(bad).unwrap();
    assert_eq!(
        first_bytes_lazy(&bad, bad.len(), 1),
        Err(Error::InvalidSymbol {
            index: last,
            byte: b'0'
        })
    );
}
