//! Extract the first bytes of a base58-encoded byte string from a prefix of
//! its symbols.
//!
//! Base58 (Bitcoin alphabet, as used by Bitcoin and Solana) writes the whole
//! byte string as one big-endian integer in base 58, so no fixed number of
//! symbols maps to a fixed number of bytes. A prefix of `m` symbols, together
//! with the total symbol count `M`, only confines the encoded integer to an
//! interval. The leading bytes are known exactly when every integer in that
//! interval has the same byte length and the same leading bytes.
//!
//! [`first_bytes`] decides that question exactly. It returns `Some` only when
//! the bytes are certain, and returns `None` only when two completions of the
//! prefix really do decode to different leading bytes. About `1.37 * n`
//! symbols plus one or two are typically enough for `n` bytes; in the worst
//! case all `M` symbols are needed.
//!
//! ```
//! let data = [0xde, 0xad, 0xbe, 0xef, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12];
//! let encoded = bs58::encode(data).into_string();
//!
//! // Hand over the whole string, or any long enough prefix of it.
//! let head = bs58_prefix::first_bytes(&encoded, encoded.len(), 4).unwrap();
//! assert_eq!(head.as_deref(), Some(&data[..4]));
//!
//! let m = bs58_prefix::symbols_needed(&encoded, 4).unwrap();
//! assert!(m < encoded.len());
//! let head = bs58_prefix::first_bytes(&encoded[..m], encoded.len(), 4).unwrap();
//! assert_eq!(head.as_deref(), Some(&data[..4]));
//! ```
//!
//! # Cost
//!
//! The answer is first sought with truncated interval arithmetic on a short
//! part of the prefix, and only if that cannot decide with more symbols, more
//! precision and finally exact arithmetic. For a random string and a prefix
//! with a few symbols to spare (the whole string included) the expected cost
//! is `O(m + n^2 log M)` word operations for a prefix of `m` symbols; the
//! worst case is `O(m + M^2)`. `COMPLEXITY.md` states and proves the bound.
//! That worst case is set by the stated total length `M`, not by the prefix
//! supplied, so `M` should be a length the caller trusts.
//! `CORRECTNESS.md` proves that the answers are the ones documented here.
//!
//! The `m` term is the cost of [`first_bytes`] validating every symbol it is
//! given.
//! [`first_bytes_lazy`] looks only at the symbols it needs, which is the
//! better choice when holding a whole long string.

#![forbid(unsafe_code)]

use std::{cmp::Ordering, fmt, sync::OnceLock};

const ALPHABET: &[u8; 58] = b"123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz";

/// Symbols folded into the big integer per pass; `58^10 < 2^64`.
const CHUNK: usize = 10;

const POW58: [u64; CHUNK + 1] = {
    let mut t = [1u64; CHUNK + 1];
    let mut i = 1;
    while i <= CHUNK {
        t[i] = t[i - 1] * 58;
        i += 1;
    }
    t
};

const INVALID: u8 = 0xff;

const DIGIT: [u8; 256] = {
    let mut t = [INVALID; 256];
    let mut i = 0;
    while i < 58 {
        t[ALPHABET[i] as usize] = i as u8;
        i += 1;
    }
    t
};

/// Why a query could not be answered at all.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Error {
    /// The input contains a byte outside the base58 alphabet.
    InvalidSymbol { index: usize, byte: u8 },
    /// The prefix has more symbols than the stated total length.
    PrefixTooLong { prefix_len: usize, total_len: usize },
    /// More bytes were requested than any string with this prefix and total
    /// length can decode to.
    OutOfRange { n: usize, max_decoded_len: usize }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match *self {
            Error::InvalidSymbol { index, byte } => {
                write!(f, "byte {byte:#04x} at index {index} is not a base58 symbol")
            }
            Error::PrefixTooLong { prefix_len, total_len } => {
                write!(f, "prefix has {prefix_len} symbols but the total length is {total_len}")
            }
            Error::OutOfRange { n, max_decoded_len } => write!(
                f,
                "{n} bytes requested but the string decodes to at most {max_decoded_len}"
            )
        }
    }
}

impl std::error::Error for Error {}

/// The first `n` decoded bytes of a base58 string of `total_len` symbols that
/// starts with `prefix`.
///
/// Returns `Ok(Some(bytes))` when every such string decodes to the same first
/// `n` bytes, and `Ok(None)` when the prefix is too short to tell. A longer
/// prefix of the same string never turns `Some` back into `None`.
///
/// Every symbol of `prefix` is validated. See [`first_bytes_lazy`] to skip
/// the symbols that do not affect the answer.
///
/// `total_len` must be the real length of the string. The worst-case cost is
/// quadratic in `total_len`, not in the length of `prefix`, and the memory
/// used is linear in it, so bound a length that comes from an untrusted
/// source before passing it here.
pub fn first_bytes(prefix: &str, total_len: usize, n: usize) -> Result<Option<Vec<u8>>, Error> {
    validate(prefix.as_bytes(), total_len)?;
    first_bytes_lazy(prefix, total_len, n)
}

/// [`first_bytes`], but looking only at the symbols it needs.
///
/// For a long string that is typically about `1.37 * n + 4` symbols, so the
/// cost does not grow with the length of `prefix`. A string of up to a few
/// hundred symbols is cheaper to settle with exact arithmetic, which reads
/// every symbol given. Symbols that are not looked at are not
/// validated: if one of them is not a base58 symbol, the result is the one a
/// valid string with the same leading symbols would give, where
/// [`first_bytes`] would return [`Error::InvalidSymbol`].
pub fn first_bytes_lazy(prefix: &str, total_len: usize, n: usize) -> Result<Option<Vec<u8>>, Error> {
    let raw = prefix.as_bytes();
    check_len(raw, total_len)?;
    let zeros = raw.iter().take_while(|&&b| b == ALPHABET[0]).count();
    if n <= zeros {
        return Ok(Some(vec![0; n]));
    }
    let unknown = total_len - raw.len();
    if zeros == raw.len() && unknown > 0 {
        // The zero run may continue: anything from all-zero bytes
        // (`total_len` of them) to a nonzero byte right after the run.
        return if n > total_len {
            Err(Error::OutOfRange {
                n,
                max_decoded_len: total_len
            })
        } else {
            Ok(None)
        };
    }
    let mut digits = Digits::after_zero_run(raw, zeros);
    match resolve(&mut digits, unknown, n - zeros, Tuning::DEFAULT, &mut Trace::default())? {
        Outcome::Determined { top, .. } => {
            let mut out = vec![0; zeros];
            out.extend_from_slice(&top);
            Ok(Some(out))
        }
        Outcome::TooShort { max_len } => Err(Error::OutOfRange {
            n,
            max_decoded_len: zeros + max_len
        }),
        Outcome::Ambiguous => Ok(None)
    }
}

/// The decoded byte length of a base58 string of `total_len` symbols that
/// starts with `prefix`, or `None` when the prefix does not determine it.
pub fn decoded_len(prefix: &str, total_len: usize) -> Result<Option<usize>, Error> {
    let raw = prefix.as_bytes();
    validate(raw, total_len)?;
    let zeros = raw.iter().take_while(|&&b| b == ALPHABET[0]).count();
    let unknown = total_len - raw.len();
    if zeros == raw.len() && unknown > 0 {
        // One unknown symbol always decodes to exactly one byte; two or more
        // can decode to fewer bytes than symbols.
        return Ok((unknown == 1).then_some(total_len));
    }
    let mut digits = Digits::after_zero_run(raw, zeros);
    match resolve(&mut digits, unknown, 0, Tuning::DEFAULT, &mut Trace::default())? {
        Outcome::Determined { len, .. } => Ok(Some(zeros + len)),
        Outcome::Ambiguous => Ok(None),
        Outcome::TooShort { .. } => unreachable!("zero bytes are always available")
    }
}

/// The smallest `m` such that the first `m` symbols of `encoded` (together
/// with its length) determine its first `n` decoded bytes.
pub fn symbols_needed(encoded: &str, n: usize) -> Result<usize, Error> {
    let total_len = encoded.len();
    // Validates every symbol (so slicing below is on ASCII boundaries) and
    // rejects `n` beyond the decoded length.
    first_bytes(encoded, total_len, n)?;
    // "Determined" is monotone in the prefix length: binary search.
    let (mut lo, mut hi) = (0, total_len);
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        // Already validated above, so the probes need not scan their prefix again.
        if first_bytes_lazy(&encoded[..mid], total_len, n)?.is_some() {
            hi = mid;
        } else {
            lo = mid + 1;
        }
    }
    Ok(lo)
}

fn check_len(raw: &[u8], total_len: usize) -> Result<(), Error> {
    if raw.len() > total_len {
        return Err(Error::PrefixTooLong {
            prefix_len: raw.len(),
            total_len
        });
    }
    Ok(())
}

fn validate(raw: &[u8], total_len: usize) -> Result<(), Error> {
    check_len(raw, total_len)?;
    match raw.iter().position(|&b| DIGIT[b as usize] == INVALID) {
        Some(index) => Err(Error::InvalidSymbol {
            index,
            byte: raw[index]
        }),
        None => Ok(())
    }
}

/// The digits after the leading zero run, converted from symbols on demand.
struct Digits<'a> {
    /// Symbols not converted yet come from here.
    raw: &'a [u8],
    /// Index of `raw[0]` in the caller's string, for error reports.
    offset: usize,
    values: Vec<u8>,
    len: usize
}

impl<'a> Digits<'a> {
    fn after_zero_run(raw: &'a [u8], zeros: usize) -> Self {
        Digits {
            raw: &raw[zeros..],
            offset: zeros,
            values: Vec::new(),
            len: raw.len() - zeros
        }
    }

    fn len(&self) -> usize {
        self.len
    }

    /// The first `count` digits, most significant first.
    fn first(&mut self, count: usize) -> Result<&[u8], Error> {
        self.values.reserve(count.saturating_sub(self.values.len()));
        while self.values.len() < count {
            let index = self.values.len();
            let byte = self.raw[index];
            match DIGIT[byte as usize] {
                INVALID => {
                    return Err(Error::InvalidSymbol {
                        index: self.offset + index,
                        byte
                    })
                }
                d => self.values.push(d)
            }
        }
        Ok(&self.values[..count])
    }
}

// ---------------------------------------------------------------------------
// The question, for the part after the leading zero bytes
// ---------------------------------------------------------------------------
//
// `digits` (first one nonzero) followed by `unknown` further digits encode an
// integer X. With Q the value of `digits` and K = `unknown`,
//
//     lo = Q * 58^K  <=  X  <=  (Q + 1) * 58^K - 1 = hi,
//
// and both ends are attained. Write f(X) = (byte length of X, its top `take`
// bytes). f is monotone, so all X agree on f exactly when f(lo) = f(hi).

#[derive(Debug, Clone, PartialEq, Eq)]
enum Outcome {
    /// Every X has byte length `len >= take` and the same top `take` bytes.
    Determined { len: usize, top: Vec<u8> },
    /// No X has `take` bytes; the longest has `max_len`.
    TooShort { max_len: usize },
    /// The longest X has at least `take` bytes, but f(lo) != f(hi).
    Ambiguous
}

/// How [`resolve`] schedules its attempts. Only the cost depends on it.
#[derive(Debug, Clone, Copy)]
struct Tuning {
    /// Symbols used by the first attempt; `None` for `1.366 * take + 4`.
    first_symbols: Option<usize>,
    /// Bits of precision beyond `6 * symbols` in the first attempt.
    slack: usize,
    /// Whether to switch to exact arithmetic once it is the cheaper attempt.
    allow_exact: bool,
    /// Whether to build `58^K` from the table of `58^(2^i)` when the
    /// precision allows, instead of by repeated squaring.
    use_table: bool
}

impl Tuning {
    const DEFAULT: Tuning = Tuning {
        first_symbols: None,
        slack: 128,
        allow_exact: true,
        use_table: true
    };
}

/// What [`resolve`] did, for tests of the cost claims.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
struct Trace {
    /// Truncated-arithmetic attempts made.
    attempts: u32,
    /// Whether exact arithmetic on the full-size integers was used.
    exact: bool
}

/// `trace` records what was done, also when the result is an error.
fn resolve(
    digits: &mut Digits<'_>,
    unknown: usize,
    take: usize,
    tuning: Tuning,
    trace: &mut Trace
) -> Result<Outcome, Error> {
    if digits.len() == 0 {
        // Only reachable with `unknown == 0`: the integer is zero.
        trace.exact = true;
        return Ok(exact(&[], unknown, take));
    }
    let total_digits = digits.len() + unknown;
    let mut symbols = tuning.first_symbols.unwrap_or_else(|| {
        // floor(1.366 t) + 4 >= ceil(t * log_58(256)) + 3
        usize::try_from(take as u128 * 1366 / 1000 + 4).unwrap_or(usize::MAX)
    });
    let mut slack = tuning.slack;
    let mut precision = 0usize;
    loop {
        let used = symbols.min(digits.len());
        precision = next_precision(precision, used, slack);
        let unknown_after_used = unknown + (digits.len() - used);
        if tuning.allow_exact && exact_is_cheaper(precision, unknown_after_used, total_digits) {
            trace.exact = true;
            return Ok(exact(digits.first(digits.len())?, unknown, take));
        }
        // Before any arithmetic: an invalid symbol is the answer, not a reason
        // to try again with more precision.
        digits.first(used)?;
        trace.attempts += 1;
        let covers_prefix = used == digits.len();
        let power = if tuning.use_table && precision <= TABLE_BITS - TABLE_MARGIN {
            pow58_from_table(unknown_after_used, precision)
        } else {
            pow58(unknown_after_used, precision)
        };
        if let Some(power) = power {
            if let Some(outcome) = attempt(digits.first(used)?, power, take, covers_prefix) {
                return Ok(outcome);
            }
        }
        symbols = symbols.saturating_mul(2);
        slack = slack.saturating_mul(2);
    }
}

/// The largest precision: every precision is a whole number of limbs.
const MAX_PRECISION: usize = usize::MAX / 64 * 64;
const _: () = assert!(MAX_PRECISION % 64 == 0 && usize::MAX - MAX_PRECISION < 64);

/// The precision of the attempt after one at `previous` bits (0 before the
/// first): at least double, also once `symbols` has stopped growing.
fn next_precision(previous: usize, symbols: usize, slack: usize) -> usize {
    precision_bits(symbols, slack)
        .max(previous.saturating_mul(2))
        .min(MAX_PRECISION)
}

/// `6 * symbols + slack`, rounded up to whole limbs.
fn precision_bits(symbols: usize, slack: usize) -> usize {
    let bits = (6 * symbols as u128 + slack as u128).div_ceil(64) * 64;
    usize::try_from(bits).unwrap_or(MAX_PRECISION)
}

/// An attempt costs about `2 log2(K) (w / 64)^2` limb operations, the exact
/// computation about `D^2 / 109`.
fn exact_is_cheaper(precision: usize, unknown: usize, total_digits: usize) -> bool {
    let log_k = (usize::BITS - unknown.leading_zeros()).max(1) as f64;
    (precision as f64).powi(2) * log_k >= 16.0 * (total_digits as f64).powi(2)
}

/// Exact arithmetic on the full-size integers: always decides.
fn exact(digits: &[u8], unknown: usize, take: usize) -> Outcome {
    let mut lo = BigUint::from_digits(digits);
    let mut hi = lo.clone();
    let mut left = unknown;
    while left > 0 {
        let step = left.min(CHUNK);
        lo.mul_add(POW58[step], 0);
        hi.mul_add(POW58[step], POW58[step] - 1);
        left -= step;
    }
    let (lo, hi) = (lo.to_be_bytes(), hi.to_be_bytes());
    if take > hi.len() {
        Outcome::TooShort { max_len: hi.len() }
    } else if lo.len() == hi.len() && lo[..take] == hi[..take] {
        Outcome::Determined {
            len: lo.len(),
            top: lo[..take].to_vec()
        }
    } else {
        Outcome::Ambiguous
    }
}

/// One try with `58^K` known only approximately (`power`), where `digits` are
/// the symbols used and K counts all symbols after them.
///
/// With `A * 2^e <= 58^K <= (A + err) * 2^e`:
///
/// ```text
///     L  = Q (A)       2^e      <=  lo  <=  Q (A + err) 2^e      = L'
///     H' = (Q+1) (A)   2^e - 1  <=  hi  <=  (Q+1) (A + err) 2^e - 1 = H
/// ```
///
/// `f(L) = f(H)` proves all X agree. If `digits` is the whole prefix
/// (`covers_prefix`), `f(L') < f(H')` proves they do not. `None` means this
/// precision (or this many symbols) cannot tell.
fn attempt(digits: &[u8], power: Pow58, take: usize, covers_prefix: bool) -> Option<Outcome> {
    let Pow58 { a, err, e } = power;
    let q = BigUint::from_digits(digits);
    let q1 = q.add_u128(1);
    let a_hi = a.add_u128(err);

    // L = outer_lo * 2^e, H = outer_hi * 2^e + (2^e - 1).
    let outer_lo = q.mul(&a);
    let outer_hi = q1.mul(&a_hi).sub_one();
    let byte_len = |mantissa: &BigUint| (mantissa.bit_len() as u128 + e).div_ceil(8);
    let len_lo = byte_len(&outer_lo);
    let len_hi = byte_len(&outer_hi);
    let take_wide = take as u128;

    if len_lo == len_hi {
        if take_wide > len_hi {
            return Some(Outcome::TooShort {
                max_len: len_hi as usize
            });
        }
        // The top `take` bytes are the number shifted right by `shift` bits.
        // Below bit `e` L is all zeros and H all ones, so they can only agree
        // if the shift removes those bits.
        let shift = 8 * (len_hi - take_wide);
        if shift >= e {
            let top = outer_lo.shr((shift - e) as usize);
            if top == outer_hi.shr((shift - e) as usize) {
                let top = top.to_be_bytes();
                debug_assert_eq!(top.len(), take);
                return Some(Outcome::Determined {
                    len: len_hi as usize,
                    top
                });
            }
        }
    }
    if !covers_prefix {
        return None;
    }

    // L' = inner_lo * 2^e, H' = inner_hi * 2^e + (2^e - 1).
    let inner_hi = q1.mul(&a).sub_one();
    if byte_len(&inner_hi) != len_hi {
        return None; // the length of hi itself is not pinned down
    }
    if take_wide > len_hi {
        return Some(Outcome::TooShort {
            max_len: len_hi as usize
        });
    }
    let inner_lo = q.mul(&a_hi);
    match byte_len(&inner_lo).cmp(&len_hi) {
        Ordering::Less => return Some(Outcome::Ambiguous),
        Ordering::Greater => return None,
        Ordering::Equal => {}
    }
    // Same length: compare as many of the top `take` bytes as lie wholly
    // above bit `e`. A difference there is a difference in the top `take`.
    let visible = take_wide.min(len_hi.saturating_sub(e.div_ceil(8)));
    if visible == 0 {
        return None;
    }
    let shift = (8 * (len_hi - visible) - e) as usize;
    (inner_lo.shr(shift) < inner_hi.shr(shift)).then_some(Outcome::Ambiguous)
}

/// `a * 2^e <= 58^K <= (a + err) * 2^e`, with `a` of at most `precision`
/// bits; exact (`err == 0`, `e == 0`) when `58^K` fits.
#[derive(Debug, Clone)]
struct Pow58 {
    a: BigUint,
    err: u128,
    e: u128
}

/// Precision of the table of `58^(2^i)`.
const TABLE_BITS: usize = 1152;
/// The table serves precisions up to `TABLE_BITS - TABLE_MARGIN`, so that an
/// entry's own error is far below one unit of the requested precision.
const TABLE_MARGIN: usize = 128;

/// Enclosures of `58^(2^i)` for every bit position `i` of a `usize`.
fn power_table() -> &'static [Pow58] {
    static TABLE: OnceLock<Vec<Pow58>> = OnceLock::new();
    TABLE.get_or_init(|| {
        let mut table = Vec::with_capacity(usize::BITS as usize);
        let mut p = Pow58 {
            a: BigUint::from_u64(58),
            err: 0,
            e: 0
        };
        for i in 0..usize::BITS {
            table.push(p.clone());
            if i + 1 < usize::BITS {
                p.square(TABLE_BITS)
                    .expect("the table precision keeps the error bound valid");
            }
        }
        table
    })
}

/// The table cut down to `precision` bits, built once per precision.
fn truncated_power_table(precision: usize) -> &'static [Pow58] {
    const SLOTS: usize = (TABLE_BITS - TABLE_MARGIN) / 64;
    static TABLES: [OnceLock<Vec<Pow58>>; SLOTS] = [const { OnceLock::new() }; SLOTS];
    TABLES[precision / 64 - 1].get_or_init(|| power_table().iter().map(|entry| entry.truncated(precision)).collect())
}

/// `58^K` as the product of the table entries for the set bits of `K`: one
/// multiplication per set bit and no squarings. The error grows with the
/// number of set bits, not with `K` (COMPLEXITY.md, Lemma 1b).
fn pow58_from_table(k: usize, precision: usize) -> Option<Pow58> {
    debug_assert!(precision >= 64 && precision % 64 == 0);
    debug_assert!(precision <= TABLE_BITS - TABLE_MARGIN);
    let table = truncated_power_table(precision);
    let mut acc: Option<Pow58> = None;
    for (i, entry) in table.iter().enumerate() {
        if (k >> i) & 1 == 1 {
            acc = Some(match acc {
                None => entry.clone(),
                Some(acc) => acc.times(entry, precision)?
            });
        }
    }
    Some(acc.unwrap_or(Pow58 {
        a: BigUint::from_u64(1),
        err: 0,
        e: 0
    }))
}

/// `(bound, shift)` with `x <= bound * 2^shift`, tight to one part in 2^31.
fn upper_bound(x: &BigUint) -> (u128, usize) {
    let bits = x.bit_len();
    if bits <= 32 {
        (u128::from(x.0.first().copied().unwrap_or(0)), 0)
    } else {
        (u128::from(x.top_32_bits()) + 1, bits - 32)
    }
}

/// An upper bound on `ceil(bound * 2^shift * err / 2^sh)`.
fn scaled_error(bound: u128, shift: usize, err: u128, sh: usize) -> Option<u128> {
    let product = bound.checked_mul(err)?;
    if product == 0 {
        Some(0)
    } else if shift >= sh {
        let up = u32::try_from(shift - sh).ok()?;
        (product.leading_zeros() >= up).then(|| product << up)
    } else {
        let down = u32::try_from(sh - shift).ok();
        Some(down.and_then(|down| product.checked_shr(down)).unwrap_or(0) + 1)
    }
}

/// Left-to-right binary exponentiation, truncating to `precision` bits after
/// every step. `None` if the precision is too small for the error bound to
/// stay valid (never for `precision >= 192`; see COMPLEXITY.md, Lemma 1).
fn pow58(k: usize, precision: usize) -> Option<Pow58> {
    debug_assert!(precision >= 64 && precision % 64 == 0);
    let mut p = Pow58 {
        a: BigUint::from_u64(1),
        err: 0,
        e: 0
    };
    if k == 0 {
        return Some(p);
    }
    p.a = BigUint::from_u64(58);
    let below_top = usize::BITS - 1 - k.leading_zeros();
    for i in (0..below_top).rev() {
        p.square(precision)?;
        if (k >> i) & 1 == 1 {
            p.times_58(precision)?;
        }
    }
    Some(p)
}

impl Pow58 {
    /// The same enclosure with `a` cut down to at most `w` bits.
    fn truncated(&self, w: usize) -> Pow58 {
        let bits = self.a.bit_len();
        if bits <= w {
            return self.clone();
        }
        let sh = bits - w;
        // ceil(err / 2^sh) for the error, plus one for the bits dropped.
        let err = u32::try_from(sh)
            .ok()
            .and_then(|sh| self.err.checked_shr(sh))
            .unwrap_or(0);
        Pow58 {
            a: self.a.shr(sh),
            err: err + 2,
            e: self.e + sh as u128
        }
    }

    /// The product of two enclosures, cut down to at most `w` bits.
    fn times(&self, other: &Pow58, w: usize) -> Option<Pow58> {
        let product = self.a.mul(&other.a);
        let sh = product.bit_len().saturating_sub(w);
        // (a + ea)(b + eb) = ab + (a eb + b ea + ea eb); each term is bounded
        // from the top bits of a and b, divided by 2^sh and rounded up, and
        // one more unit covers the bits dropped from ab.
        let err = if self.err == 0 && other.err == 0 {
            u128::from(sh > 0)
        } else {
            let (bound_a, shift_a) = upper_bound(&self.a);
            let (bound_b, shift_b) = upper_bound(&other.a);
            scaled_error(bound_a, shift_a, other.err, sh)?
                .checked_add(scaled_error(bound_b, shift_b, self.err, sh)?)?
                .checked_add(scaled_error(self.err, 0, other.err, sh)?)?
                .checked_add(1)?
        };
        Some(Pow58 {
            a: product.shr(sh),
            err,
            e: self.e + other.e + sh as u128
        })
    }

    fn square(&mut self, w: usize) -> Option<()> {
        let sq = self.a.mul(&self.a);
        self.e *= 2;
        let bits = sq.bit_len();
        if bits <= w {
            debug_assert_eq!(self.err, 0);
            self.a = sq;
            return Some(());
        }
        let sh = bits - w;
        self.err = if self.err == 0 {
            1
        } else {
            // `a` has exactly `w` bits, so `sh` is `w - 1` or `w`, and
            //   (a + err)^2 = a^2 + 2 a err + err^2
            //   2 a err < (a32 + 1) err 2^(w - 31),   err^2 < 2^(w - 1) <= 2^sh.
            debug_assert_eq!(self.a.bit_len(), w);
            let err_bits = (u128::BITS - self.err.leading_zeros()) as usize;
            if err_bits > 90 || 2 * err_bits > w - 1 {
                return None;
            }
            let a32 = u128::from(self.a.top_32_bits());
            (((a32 + 1) * self.err) >> (sh - (w - 31))) + 3
        };
        self.a = sq.shr(sh);
        self.e += sh as u128;
        Some(())
    }

    fn times_58(&mut self, w: usize) -> Option<()> {
        self.a.mul_add(58, 0);
        let bits = self.a.bit_len();
        if bits <= w {
            debug_assert_eq!(self.err, 0);
            return Some(());
        }
        let sh = bits - w;
        self.err = if self.err == 0 {
            1
        } else {
            (self.err.checked_mul(58)? >> sh) + 2
        };
        self.a = self.a.shr(sh);
        self.e += sh as u128;
        Some(())
    }
}

// ---------------------------------------------------------------------------
// Unsigned big integers
// ---------------------------------------------------------------------------

/// Little-endian limbs, no trailing zero limb.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct BigUint(Vec<u64>);

impl BigUint {
    fn from_u64(v: u64) -> Self {
        BigUint(if v == 0 { vec![] } else { vec![v] })
    }

    /// The value of base-58 digits, most significant first.
    fn from_digits(digits: &[u8]) -> Self {
        let mut out = BigUint::default();
        for chunk in digits.chunks(CHUNK) {
            let value = chunk.iter().fold(0u64, |acc, &d| acc * 58 + u64::from(d));
            out.mul_add(POW58[chunk.len()], value);
        }
        out
    }

    fn trim(mut self) -> Self {
        while self.0.last() == Some(&0) {
            self.0.pop();
        }
        self
    }

    /// `self = self * mul + add`.
    fn mul_add(&mut self, mul: u64, add: u64) {
        let mut carry = u128::from(add);
        for limb in &mut self.0 {
            let v = u128::from(*limb) * u128::from(mul) + carry;
            *limb = v as u64;
            carry = v >> 64;
        }
        if carry != 0 {
            self.0.push(carry as u64);
        }
    }

    fn add_u128(&self, v: u128) -> Self {
        let mut out = self.0.clone();
        let mut carry = v;
        let mut i = 0;
        while carry != 0 {
            if i == out.len() {
                out.push(0);
            }
            let sum = u128::from(out[i]) + (carry & u128::from(u64::MAX));
            out[i] = sum as u64;
            carry = (carry >> 64) + (sum >> 64);
            i += 1;
        }
        BigUint(out)
    }

    /// `self - 1`; `self` must not be zero.
    fn sub_one(mut self) -> Self {
        debug_assert!(!self.0.is_empty());
        for limb in &mut self.0 {
            let (v, borrow) = limb.overflowing_sub(1);
            *limb = v;
            if !borrow {
                break;
            }
        }
        self.trim()
    }

    fn mul(&self, other: &Self) -> Self {
        if self.0.is_empty() || other.0.is_empty() {
            return BigUint::default();
        }
        let mut out = vec![0u64; self.0.len() + other.0.len()];
        for (i, &x) in self.0.iter().enumerate() {
            let mut carry = 0u128;
            for (j, &y) in other.0.iter().enumerate() {
                let v = u128::from(out[i + j]) + u128::from(x) * u128::from(y) + carry;
                out[i + j] = v as u64;
                carry = v >> 64;
            }
            out[i + other.0.len()] = carry as u64;
        }
        BigUint(out).trim()
    }

    fn bit_len(&self) -> usize {
        match self.0.last() {
            None => 0,
            Some(top) => self.0.len() * 64 - top.leading_zeros() as usize
        }
    }

    fn shr(&self, bits: usize) -> Self {
        let (limbs, bits) = (bits / 64, (bits % 64) as u32);
        if limbs >= self.0.len() {
            return BigUint::default();
        }
        let src = &self.0[limbs..];
        if bits == 0 {
            return BigUint(src.to_vec());
        }
        let out = (0..src.len())
            .map(|i| (src[i] >> bits) | (src.get(i + 1).copied().unwrap_or(0) << (64 - bits)))
            .collect();
        BigUint(out).trim()
    }

    /// The top 32 bits; `self` must have at least 32.
    fn top_32_bits(&self) -> u64 {
        self.shr(self.bit_len() - 32).0[0]
    }

    /// Big-endian bytes without leading zeros (empty for zero).
    fn to_be_bytes(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(self.0.len() * 8);
        let mut limbs = self.0.iter().rev();
        if let Some(top) = limbs.next() {
            let bytes = top.to_be_bytes();
            let skip = bytes.iter().take_while(|&&b| b == 0).count();
            out.extend_from_slice(&bytes[skip..]);
        }
        for limb in limbs {
            out.extend_from_slice(&limb.to_be_bytes());
        }
        out
    }
}

impl Ord for BigUint {
    fn cmp(&self, other: &Self) -> Ordering {
        self.0
            .len()
            .cmp(&other.0.len())
            .then_with(|| self.0.iter().rev().cmp(other.0.iter().rev()))
    }
}

impl PartialOrd for BigUint {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `super::resolve` on digit values instead of symbols.
    fn resolve(digits: &[u8], unknown: usize, take: usize, tuning: Tuning) -> (Outcome, Trace) {
        let symbols: Vec<u8> = digits.iter().map(|&d| ALPHABET[d as usize]).collect();
        let mut digits = Digits::after_zero_run(&symbols, 0);
        let mut trace = Trace::default();
        let outcome = super::resolve(&mut digits, unknown, take, tuning, &mut trace).unwrap();
        (outcome, trace)
    }

    /// An invalid symbol among those an attempt needs is reported before any
    /// arithmetic, not after escalating to the exact computation.
    #[test]
    fn invalid_symbol_is_reported_without_arithmetic() {
        let mut rng = Rng(2718);
        let digits = rng.digits(5600);
        for at in [0usize, 10, 20] {
            for tuning in [Tuning::DEFAULT, NO_EXACT, SQUARING] {
                let mut symbols: Vec<u8> = digits.iter().map(|&d| ALPHABET[d as usize]).collect();
                symbols[at] = b'0';
                let mut digits = Digits::after_zero_run(&symbols, 0);
                let mut trace = Trace::default();
                let result = super::resolve(&mut digits, 0, 16, tuning, &mut trace);
                assert_eq!(result, Err(Error::InvalidSymbol { index: at, byte: b'0' }));
                assert_eq!(
                    trace,
                    Trace {
                        attempts: 0,
                        exact: false
                    },
                    "at {at} {tuning:?}"
                );
            }
        }
        // A symbol the first attempt does not need is not looked at.
        let mut symbols: Vec<u8> = digits.iter().map(|&d| ALPHABET[d as usize]).collect();
        symbols[200] = b'0';
        let mut lazy = Digits::after_zero_run(&symbols, 0);
        let mut trace = Trace::default();
        let result = super::resolve(&mut lazy, 0, 16, Tuning::DEFAULT, &mut trace);
        assert!(matches!(result, Ok(Outcome::Determined { .. })));
        assert_eq!(
            trace,
            Trace {
                attempts: 1,
                exact: false
            }
        );
    }

    /// When escalation does reach an invalid symbol, it stops there.
    #[test]
    fn invalid_symbol_stops_an_escalation() {
        let mut bytes = vec![0xffu8; 3000];
        bytes[0] = 1;
        let mut symbols: Vec<u8> = digits_of(&bytes).iter().map(|&d| ALPHABET[d as usize]).collect();
        symbols[30] = b'l';
        let mut digits = Digits::after_zero_run(&symbols, 0);
        let mut trace = Trace::default();
        let result = super::resolve(&mut digits, 0, 1, Tuning::DEFAULT, &mut trace);
        assert_eq!(result, Err(Error::InvalidSymbol { index: 30, byte: b'l' }));
        // The first attempt reads 5 symbols, the fourth would read 40.
        assert_eq!(
            trace,
            Trace {
                attempts: 3,
                exact: false
            }
        );
    }

    /// Truncated arithmetic only, starting as coarse as it gets.
    const COARSE: Tuning = Tuning {
        first_symbols: Some(1),
        slack: 58,
        allow_exact: false,
        use_table: true
    };
    /// The same by repeated squaring.
    const COARSE_SQUARING: Tuning = Tuning {
        use_table: false,
        ..COARSE
    };
    /// The default schedule without the exact shortcut.
    const NO_EXACT: Tuning = Tuning {
        allow_exact: false,
        ..Tuning::DEFAULT
    };
    /// The default schedule by repeated squaring.
    const SQUARING: Tuning = Tuning {
        use_table: false,
        ..Tuning::DEFAULT
    };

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
        fn digits(&mut self, len: usize) -> Vec<u8> {
            let mut d: Vec<u8> = (0..len).map(|_| self.below(58) as u8).collect();
            if let Some(first) = d.first_mut() {
                *first = 1 + self.below(57) as u8;
            }
            d
        }
        fn bytes(&mut self, len: usize) -> Vec<u8> {
            let mut b: Vec<u8> = (0..len).map(|_| self.next() as u8).collect();
            if let Some(first) = b.first_mut() {
                *first |= 1;
            }
            b
        }
    }

    /// Base-58 digits of a big-endian integer with a nonzero first byte.
    fn digits_of(bytes: &[u8]) -> Vec<u8> {
        let mut num = bytes.to_vec();
        let mut out = Vec::new();
        while !num.is_empty() {
            let mut rem = 0u32;
            for b in &mut num {
                let v = rem * 256 + u32::from(*b);
                *b = (v / 58) as u8;
                rem = v % 58;
            }
            out.push(rem as u8);
            let skip = num.iter().take_while(|&&b| b == 0).count();
            num.drain(..skip);
        }
        out.reverse();
        out
    }

    fn pow58_exact(k: usize) -> BigUint {
        let mut p = BigUint::from_u64(1);
        for _ in 0..k {
            p.mul_add(58, 0);
        }
        p
    }

    fn shl(x: &BigUint, bits: u128) -> BigUint {
        let mut out = x.clone();
        for _ in 0..bits {
            out.mul_add(2, 0);
        }
        out
    }

    /// Precisions are whole limbs, at least double from one attempt to the
    /// next, and stop at the largest whole number of limbs.
    #[test]
    fn precision_schedule() {
        assert_eq!(next_precision(0, 1, 128), 192);
        assert_eq!(next_precision(0, 1, 58), 64);
        assert_eq!(next_precision(0, 91, 128), 704);
        assert_eq!(next_precision(704, 182, 256), 1408);
        // Symbols capped: the precision still doubles.
        assert_eq!(next_precision(704, 91, 256), 1408);
        assert_eq!(next_precision(1408, 91, 512), 2816);
        // More symbols than the doubling accounts for.
        assert_eq!(next_precision(192, 1000, 256), 6272);

        let mut precision = 0;
        let mut slack = 128usize;
        let mut seen_max = false;
        for _ in 0..80 {
            let next = next_precision(precision, 5, slack);
            assert_eq!(next % 64, 0);
            assert!(next >= precision.saturating_mul(2).min(MAX_PRECISION));
            seen_max |= next == MAX_PRECISION;
            precision = next;
            slack = slack.saturating_mul(2);
        }
        assert!(seen_max);
        assert_eq!(next_precision(MAX_PRECISION, 5, usize::MAX), MAX_PRECISION);
        assert_eq!(next_precision(0, usize::MAX, usize::MAX), MAX_PRECISION);
    }

    #[test]
    fn pow_table() {
        assert_eq!(POW58[0], 1);
        assert_eq!(POW58[2], 3364);
        assert_eq!(POW58[CHUNK], 58u64.pow(CHUNK as u32));
    }

    #[test]
    fn digit_table_matches_alphabet() {
        assert_eq!(DIGIT.iter().filter(|&&d| d != INVALID).count(), 58);
        for (i, &c) in ALPHABET.iter().enumerate() {
            assert_eq!(DIGIT[c as usize] as usize, i);
        }
        for c in [b'0', b'O', b'I', b'l', b' ', 0x80, 0xff] {
            assert_eq!(DIGIT[c as usize], INVALID);
        }
    }

    #[test]
    fn biguint_matches_u128() {
        let mut big = BigUint::default();
        let mut small = 0u128;
        assert!(big.to_be_bytes().is_empty());
        for (mul, add) in [(58, 57), (POW58[10], POW58[10] - 1), (POW58[7], 12345), (58, 0)] {
            big.mul_add(mul, add);
            small = small * u128::from(mul) + u128::from(add);
            let bytes = small.to_be_bytes();
            let skip = bytes.iter().take_while(|&&b| b == 0).count();
            assert_eq!(big.to_be_bytes(), &bytes[skip..]);
        }
    }

    #[test]
    fn biguint_carries_across_limbs() {
        let mut big = BigUint(vec![u64::MAX, u64::MAX]);
        big.mul_add(2, 1);
        // (2^128 - 1) * 2 + 1 = 2^129 - 1
        assert_eq!(big.0, vec![u64::MAX, u64::MAX, 1]);
        assert_eq!(big.to_be_bytes().len(), 17);
        assert_eq!(big.to_be_bytes()[0], 1);
    }

    fn big(v: u128) -> BigUint {
        BigUint(vec![v as u64, (v >> 64) as u64]).trim()
    }

    #[test]
    fn biguint_ops_match_u128() {
        let mut rng = Rng(11);
        let mut samples = vec![0u128, 1, 2, u64::MAX as u128, u64::MAX as u128 + 1, u128::MAX];
        for _ in 0..200 {
            let v = (u128::from(rng.next()) << 64) | u128::from(rng.next());
            samples.push(v >> rng.below(128));
        }
        for &x in &samples {
            assert_eq!(big(x).bit_len(), (128 - x.leading_zeros()) as usize);
            for sh in [0, 1, 31, 63, 64, 65, 100, 127, 128, 500] {
                assert_eq!(
                    big(x).shr(sh),
                    big(x.checked_shr(sh as u32).unwrap_or(0)),
                    "{x} >> {sh}"
                );
            }
            if x != 0 {
                assert_eq!(big(x).sub_one(), big(x - 1));
            }
            if x >> 32 != 0 {
                let top = x >> (128 - x.leading_zeros() - 32);
                assert_eq!(big(x).top_32_bits(), top as u64);
            }
            for &y in samples.iter().take(40) {
                assert_eq!(big(x).cmp(&big(y)), x.cmp(&y));
                if let Some(sum) = x.checked_add(y) {
                    assert_eq!(big(x).add_u128(y), big(sum));
                }
                let (xs, ys) = (x >> 64, y >> 64);
                assert_eq!(big(xs).mul(&big(ys)), big(xs * ys));
            }
        }
        // Carries out of the top limb.
        assert_eq!(big(u128::MAX).add_u128(1).0, vec![0, 0, 1]);
        assert_eq!(big(u128::MAX).add_u128(u128::MAX).0, vec![u64::MAX - 1, u64::MAX, 1]);
        assert_eq!(BigUint(vec![0, 0, 1]).sub_one(), big(u128::MAX));
        // A product wider than u128, against repeated multiplication.
        let p = pow58_exact(40);
        assert_eq!(pow58_exact(17).mul(&pow58_exact(23)), p);
        assert_eq!(p.mul(&BigUint::default()), BigUint::default());
    }

    #[test]
    fn digits_roundtrip() {
        assert_eq!(BigUint::from_digits(&[]), BigUint::default());
        assert_eq!(BigUint::from_digits(&[57, 57]), big(58 * 58 - 1));
        let mut rng = Rng(5);
        for len in 1..60 {
            let bytes = rng.bytes(len);
            assert_eq!(BigUint::from_digits(&digits_of(&bytes)).to_be_bytes(), bytes);
        }
    }

    /// Lemma 1 of COMPLEXITY.md: the enclosure holds and `err <= 11 K`.
    #[test]
    fn pow58_encloses_the_power() {
        for w in [64usize, 128, 192, 256] {
            for k in 0..=420usize {
                let p = pow58(k, w).unwrap_or_else(|| panic!("k {k} w {w}"));
                let exact = pow58_exact(k);
                assert!(p.a.bit_len() <= w);
                assert!(shl(&p.a, p.e) <= exact, "lower bound, k {k} w {w}");
                assert!(shl(&p.a.add_u128(p.err), p.e) >= exact, "upper bound, k {k} w {w}");
                assert!(p.err <= 11 * k as u128, "err {} for k {k} w {w}", p.err);
                if exact.bit_len() <= w {
                    assert_eq!((p.a, p.err, p.e), (exact, 0, 0));
                } else {
                    assert_eq!(p.a.bit_len(), w);
                }
            }
        }
        // Largest exponent: the error stays within the bound the code relies on.
        let p = pow58(usize::MAX, 192).unwrap();
        assert!(p.err <= 11 * usize::MAX as u128);
        assert_eq!(p.a.bit_len(), 192);
    }

    /// Lemma 1b of COMPLEXITY.md: the enclosure holds and the error is at
    /// most 13 units per set bit of K, however large K is.
    #[test]
    fn pow58_from_table_encloses_the_power() {
        let widths = [64usize, 128, 192, 704, TABLE_BITS - TABLE_MARGIN];
        for w in widths {
            for k in (0..=420usize).chain([511, 512, 1023, 1024, 4095, 5600]) {
                let p = pow58_from_table(k, w).unwrap_or_else(|| panic!("k {k} w {w}"));
                let exact = pow58_exact(k);
                assert!(p.a.bit_len() <= w);
                assert!(shl(&p.a, p.e) <= exact, "lower bound, k {k} w {w}");
                assert!(shl(&p.a.add_u128(p.err), p.e) >= exact, "upper bound, k {k} w {w}");
                assert!(
                    p.err <= 13 * u128::from(k.count_ones()),
                    "err {} for k {k} w {w}",
                    p.err
                );
                if exact.bit_len() <= w {
                    assert_eq!((p.a, p.err, p.e), (exact, 0, 0));
                } else {
                    assert_eq!(p.a.bit_len(), w);
                }
            }
        }
        // Beyond what can be checked against an exact power: the table and
        // repeated squaring must enclose a common value.
        let mut rng = Rng(808);
        let mut ks = vec![usize::MAX, usize::MAX - 1, 1 << 63, (1 << 40) + 1];
        ks.extend((0..60).map(|_| rng.next() as usize >> rng.below(60)));
        for k in ks {
            for w in [192usize, 704, TABLE_BITS - TABLE_MARGIN] {
                let t = pow58_from_table(k, w).unwrap();
                let s = pow58(k, w).unwrap();
                assert!(
                    t.err <= 13 * u128::from(k.count_ones()),
                    "err {} for k {k} w {w}",
                    t.err
                );
                // Compare at the coarser of the two exponents.
                let e = t.e.max(s.e);
                let lo = |p: &Pow58| p.a.shr((e - p.e) as usize);
                let hi = |p: &Pow58| p.a.add_u128(p.err).shr((e - p.e) as usize).add_u128(1);
                assert!(lo(&t) <= hi(&s) && lo(&s) <= hi(&t), "k {k} w {w}");
            }
        }
    }

    #[test]
    fn power_table_entries_are_enclosures() {
        let table = power_table();
        assert_eq!(table.len(), usize::BITS as usize);
        for (i, entry) in table.iter().enumerate().take(9) {
            let exact = pow58_exact(1 << i);
            assert!(shl(&entry.a, entry.e) <= exact);
            assert!(shl(&entry.a.add_u128(entry.err), entry.e) >= exact);
        }
        for (i, entry) in table.iter().enumerate() {
            assert!(entry.a.bit_len() <= TABLE_BITS);
            assert!(entry.err <= 11 << i, "entry {i}: {}", entry.err);
        }
    }

    #[test]
    fn error_scaling_rounds_up() {
        assert_eq!(scaled_error(0, 5, 7, 3), Some(0));
        assert_eq!(scaled_error(7, 5, 0, 3), Some(0));
        // 6 * 2^5 * 3 / 2^3 = 72 exactly; shifting down adds one for rounding.
        assert_eq!(scaled_error(6, 5, 3, 3), Some(72));
        assert_eq!(scaled_error(6, 0, 3, 2), Some(5)); // ceil(18 / 4) = 5
        assert_eq!(scaled_error(6, 0, 3, 1), Some(10)); // 9, bounded by 10
        assert_eq!(scaled_error(6, 0, 3, 500), Some(1));
        assert_eq!(scaled_error(u128::MAX, 0, 2, 0), None);
        assert_eq!(scaled_error(1, 200, 1, 0), None);
        assert_eq!(scaled_error(1, 127, 1, 0), Some(1 << 127));
        assert_eq!(scaled_error(2, 127, 1, 0), None);

        let small = BigUint::from_u64(3364);
        assert_eq!(upper_bound(&small), (3364, 0));
        assert_eq!(upper_bound(&BigUint::default()), (0, 0));
        let wide = pow58_exact(30);
        let (bound, shift) = upper_bound(&wide);
        assert_eq!(shift, wide.bit_len() - 32);
        assert!(shl(&BigUint::from_u64(bound as u64), shift as u128) > wide);
        assert!(shl(&BigUint::from_u64(bound as u64 - 1), shift as u128) <= wide);
    }

    #[test]
    fn pow58_refuses_precision_too_small_for_its_error() {
        // err grows like K; at 64 bits it soon outgrows 2^31.5.
        assert!(pow58(usize::MAX, 64).is_none());
    }

    fn check_all_splits(digits: &[u8], takes: &[usize]) {
        for used in 1..=digits.len() {
            let unknown = digits.len() - used;
            for &take in takes {
                let want = exact(&digits[..used], unknown, take);
                for tuning in [COARSE, COARSE_SQUARING, NO_EXACT, SQUARING, Tuning::DEFAULT] {
                    let (got, _) = resolve(&digits[..used], unknown, take, tuning);
                    assert_eq!(got, want, "digits {digits:?} used {used} take {take} {tuning:?}");
                }
            }
        }
    }

    #[test]
    fn truncated_arithmetic_agrees_with_exact_on_random_digits() {
        let mut rng = Rng(0x1234_5678_9ABC_DEF1);
        for _ in 0..250 {
            let len = 1 + rng.below(70);
            let digits = rng.digits(len);
            let bytes = len * 3 / 4;
            check_all_splits(&digits, &[0, 1, 2, 3, 5, 8, 13, bytes, bytes + 1, len, len + 1]);
        }
    }

    #[test]
    fn truncated_arithmetic_agrees_with_exact_at_boundaries() {
        for len in 1..=45usize {
            let mut cases = vec![vec![0xffu8; len]];
            let mut v = vec![0u8; len];
            v[0] = 1;
            cases.push(v.clone());
            *v.last_mut().unwrap() |= 1;
            cases.push(v);
            let mut v = vec![0xffu8; len];
            v[0] = 1;
            cases.push(v);
            let mut v = vec![0u8; len];
            v[0] = 2;
            cases.push(v);
            if len > 3 {
                let mut v = vec![0xa5u8; len];
                v[2..].fill(0xff);
                cases.push(v.clone());
                v[2..].fill(0);
                cases.push(v);
            }
            for case in cases {
                check_all_splits(&digits_of(&case), &[0, 1, 2, 3, 4, len - 1, len, len + 1]);
            }
        }
    }

    #[test]
    fn empty_digits_are_zero() {
        assert_eq!(
            resolve(&[], 0, 0, Tuning::DEFAULT).0,
            Outcome::Determined { len: 0, top: vec![] }
        );
        assert_eq!(resolve(&[], 0, 1, Tuning::DEFAULT).0, Outcome::TooShort { max_len: 0 });
    }

    /// The cost claim: with the whole string (or a prefix with slack) one
    /// truncated attempt on a few dozen symbols settles a typical string.
    #[test]
    fn typical_strings_take_one_cheap_attempt() {
        let mut rng = Rng(99);
        for _ in 0..40 {
            let digits = digits_of(&rng.bytes(3000));
            for take in [1usize, 4, 32, 100] {
                let first = take * 1366 / 1000 + 4;
                for used in [first, first + 10, digits.len() / 2, digits.len()] {
                    let (outcome, trace) = resolve(&digits[..used], digits.len() - used, take, Tuning::DEFAULT);
                    assert!(matches!(outcome, Outcome::Determined { .. }));
                    assert_eq!(
                        trace,
                        Trace {
                            attempts: 1,
                            exact: false
                        },
                        "take {take} used {used}"
                    );
                }
            }
        }
    }

    /// Not covered by the proof, but observed: prefixes too short to
    /// determine the bytes are recognised without exact arithmetic too.
    #[test]
    fn short_prefixes_of_typical_strings_stay_cheap() {
        let mut rng = Rng(123);
        let mut ambiguous = 0;
        for _ in 0..40 {
            let digits = digits_of(&rng.bytes(3000));
            for take in [1usize, 4, 32] {
                for used in 1..=take * 1366 / 1000 + 4 {
                    let (outcome, trace) = resolve(&digits[..used], digits.len() - used, take, Tuning::DEFAULT);
                    ambiguous += usize::from(outcome == Outcome::Ambiguous);
                    assert!(
                        !trace.exact && trace.attempts <= 2,
                        "take {take} used {used}: {trace:?}"
                    );
                }
            }
        }
        assert!(ambiguous > 1000);
    }

    /// `01 ff .. ff`: one below a change of the first byte. Probing with few
    /// symbols fails, so the attempts escalate to the whole prefix.
    #[test]
    fn hard_string_takes_several_attempts() {
        let mut bytes = vec![0xffu8; 3000];
        bytes[0] = 1;
        let digits = digits_of(&bytes);
        for used in [40, digits.len() / 2, digits.len() - 1] {
            let (outcome, trace) = resolve(&digits[..used], digits.len() - used, 1, Tuning::DEFAULT);
            assert_eq!(outcome, Outcome::Ambiguous);
            assert!(trace.attempts >= 2 || trace.exact, "used {used}: {trace:?}");
        }
        let (outcome, trace) = resolve(&digits, 0, 1, Tuning::DEFAULT);
        assert_eq!(
            outcome,
            Outcome::Determined {
                len: 3000,
                top: vec![1]
            }
        );
        assert!(trace.attempts >= 2 || trace.exact, "{trace:?}");
    }

    /// At Solana sizes exact arithmetic is the cheapest attempt and is used
    /// straight away.
    #[test]
    fn small_strings_use_exact_arithmetic_directly() {
        let mut rng = Rng(3);
        let digits = digits_of(&rng.bytes(64));
        let (_, trace) = resolve(&digits[..20], digits.len() - 20, 4, Tuning::DEFAULT);
        assert_eq!(
            trace,
            Trace {
                attempts: 0,
                exact: true
            }
        );
    }
}
