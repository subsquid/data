# Correctness of `bs58-prefix`

This note states what the public functions return and proves that the code
returns it. `COMPLEXITY.md` covers the cost, and no cost claim is used here.
The one thing taken from that document is the error-growth bound of its
Lemma 1, used in Lemma 4.2 to show that a routine never gives up and that
building the power table cannot panic. No answer depends on it.

The proof is a paper proof against the source, read line by line. It is not
machine-checked. Its scope is the Rust source as written: it assumes integer
arithmetic, slices and `Vec` behave as the language specifies.

## 1. Specification

**Base58.** The alphabet has 58 symbols; symbol `1` has digit value 0. A
*valid string* is a sequence of alphabet symbols. Let $s$ be valid, with $z$
leading `1`s followed by $D$ further symbols whose digit values, read as a
base-58 numeral, give the integer $X$. Then

$$\mathrm{decode}(s) = \underbrace{00 \cdots 00}_{z} \,\Vert\, \mathrm{bytes}(X),$$

where $\mathrm{bytes}(X)$ is the big-endian representation of $X$ without
leading zero bytes (empty for $X = 0$). If $D > 0$, the first of the $D$
symbols is not `1`, so $X \ge 58^{D-1} \ge 1$. This is the Bitcoin/Solana
definition, and the one the `bs58` crate implements; the test suite compares
against that crate.

**Completions.** For a valid prefix $p$ and $M \ge |p|$, let $C(p, M)$ be the
set of valid strings of length $M$ that start with $p$. It is never empty. Let
$\Lambda(p, M)$ be the largest $|\mathrm{decode}(s)|$ over $s \in C(p, M)$.

**`first_bytes(p, M, n)`** must return, checking in this order:

1. `Err(PrefixTooLong)` if $|p| > M$;
2. `Err(InvalidSymbol { index, byte })` for the first byte of $p$ outside the
   alphabet, if there is one;
3. `Err(OutOfRange { n, max_decoded_len: Λ })` if $n > \Lambda(p, M)$;
4. `Ok(Some(b))` if every $s \in C(p, M)$ has $|\mathrm{decode}(s)| \ge n$ and
   the same first $n$ bytes $b$;
5. `Ok(None)` otherwise.

**`decoded_len(p, M)`** must return the errors of items 1 and 2, then
`Ok(Some(ℓ))` if every $s \in C(p, M)$ decodes to exactly $\ell$ bytes, and
`Ok(None)` otherwise.

**`symbols_needed(s, n)`** must return the error `first_bytes(s, |s|, n)`
returns, if any, and otherwise the least $m$ for which
`first_bytes(s[..m], |s|, n)` is `Ok(Some(_))`.

**`first_bytes_lazy(p, M, n)`** is specified relative to `first_bytes` in
Theorem 4.

## 2. Reduction to an interval of integers

Fix a valid $p$ with $|p| \le M$. Let $z$ be its number of leading `1`s,
$m' = |p| - z$, $K = M - |p|$ and $t = n - z$.

**Lemma 2.1 (inside the zero run).** *If $n \le z$, every $s \in C(p, M)$ has
at least $n$ decoded bytes and its first $n$ are zero.* Every completion
starts with $z$ symbols `1`, hence decodes to at least $z$ zero bytes.
$\square$

**Lemma 2.2 (open zero run).** *Let $m' = 0$ and $K \ge 1$. Then
$\Lambda = M$. If $z < n \le M$, the first $n$ bytes are not determined. All
completions have the same decoded length exactly when $K = 1$, and then it is
$M$.*

*Proof.* A string with $z'$ leading `1`s and $D'$ further symbols decodes to
$z' + |\mathrm{bytes}(X)|$ bytes with $X < 58^{D'} \le 256^{D'}$, so to at most
its own length; the string of $M$ symbols `1` attains $M$. That string has
byte $z$ (counting from 0) equal to zero. The completion $p\,2\,1^{K-1}$ has
$X = 58^{K-1} \ge 1$, so either it has fewer than $n$ bytes or its byte $z$
is the nonzero top byte of $X$. Either way the two disagree on the first
$n > z$ bytes. For lengths: if $K = 1$ the completion is $p\,c$, which
decodes to $M$ zero bytes ($c$ = `1`) or to $z$ zeros and one byte. If
$K \ge 2$, $p\,2\,1^{K-1}$ decodes to
$z + \lfloor (K-1) \log_{256} 58 \rfloor + 1 \le z + K - 1 < M$ bytes.
$\square$

**Lemma 2.3 (the interval).** *Let $m' \ge 1$, let $Q$ be the value of the
$m'$ digits of $p$ after the zero run, and*

$$\mathit{lo} = Q \cdot 58^K, \qquad \mathit{hi} = (Q+1) \cdot 58^K - 1 .$$

*Then $Q \ge 1$, and $s \mapsto X$ is a bijection from $C(p, M)$ onto the
integers of $[\mathit{lo}, \mathit{hi}]$, with
$\mathrm{decode}(s) = 0^z \Vert \mathrm{bytes}(X)$.*

*Proof.* The symbol of $p$ at position $z$ is not `1`, so every completion has
exactly $z$ leading `1`s and $Q \ge 58^{m'-1}$. The $K$ free symbols are the
base-58 numerals of $K$ digits, that is the integers of $[0, 58^K)$, and
$X = Q \cdot 58^K + {}$ that integer. $\square$

If $m' = 0$ and $K = 0$, $C(p, M) = \{p\}$ and $X = 0$; put
$\mathit{lo} = \mathit{hi} = 0$, and Lemma 2.3's conclusion holds too.

**The function $f$.** For an integer $Y$ let $\beta(Y) = |\mathrm{bytes}(Y)|$,
and for $t \le \beta(Y)$ let
$\tau_t(Y) = \lfloor Y / 256^{\beta(Y) - t} \rfloor$, the integer spelled by
the top $t$ bytes of $Y$.

**Lemma 2.4 (monotonicity).** *$\beta$ is non-decreasing. If
$Y \le Y'$, $\beta(Y) = \beta(Y') = B$ and $t \le B$, then
$\tau_t(Y) \le \tau_t(Y')$. If moreover $\tau_t(Y) = \tau_t(Y')$, every
integer between them has $\beta = B$ and the same $\tau_t$, and
$\tau_v(Y) = \tau_v(Y')$ for every $v \le t$.* All of this is immediate from
$\beta(Y) = \min\{b : Y < 256^b\}$ and the floor being non-decreasing.
$\square$

**Definition (the target outcome).** For $\mathit{lo} \le \mathit{hi}$ and
$t \ge 0$ let $O^*$ be

- `TooShort { max_len: β(hi) }` if $t > \beta(\mathit{hi})$;
- `Determined { len: B, top }` if $\beta(\mathit{lo}) = \beta(\mathit{hi}) = B \ge t$
  and $\tau_t(\mathit{lo}) = \tau_t(\mathit{hi})$, where `top` is that value
  written as exactly $t$ bytes;
- `Ambiguous` otherwise.

**Lemma 2.5 (the target outcome is the specification).** *In the setting of
Lemma 2.3, with $t = n - z \ge 0$:*

- *$\Lambda = z + \beta(\mathit{hi})$, so $n > \Lambda$ iff $O^*$ is
  `TooShort`;*
- *if $t \ge 1$: every completion has at least $n$ bytes and the same first
  $n$ bytes iff $O^*$ is `Determined`, and then those bytes are
  $0^z \Vert \mathit{top}$;*
- *every completion has the same decoded length iff
  $\beta(\mathit{lo}) = \beta(\mathit{hi})$, and that length is
  $z + \beta(\mathit{lo})$.*

*Proof.* By Lemma 2.3 the decoded lengths are $z + \beta(X)$ for
$X \in [\mathit{lo}, \mathit{hi}]$, and a completion with at least $n$ bytes
has first $n$ bytes $0^z \Vert$ the top $t$ bytes of $X$. The first and third
bullets follow because $\beta$ is non-decreasing and both ends occur.

For the second bullet, "if" is Lemma 2.4. For "only if", suppose every
completion has at least $n$ bytes and the same first $n$. Then
$t \le \beta(\mathit{lo}) \le \beta(\mathit{hi})$, so $O^*$ is not
`TooShort`. The two lengths are equal: otherwise, with
$b = \beta(\mathit{lo}) \ge 1$, the interval contains both $256^b - 1$ and
$256^b$, whose top byte is `ff` and `01` respectively, and $t \ge 1$. With
equal lengths, the common first $n$ bytes give
$\tau_t(\mathit{lo}) = \tau_t(\mathit{hi})$, so $O^*$ is `Determined`.
$\square$

The restriction to $t \ge 1$ matters. At $t = 0$ every completion trivially
agrees on zero bytes, yet $O^*$ is `Ambiguous` whenever the lengths differ
(prefix `6` with $M = 88$: 64 or 65 bytes). `first_bytes` never asks that
question: it answers $n \le z$ before calling `resolve`. `decoded_len` asks
it on purpose, and uses the third bullet.

## 3. The big-integer routines

`BigUint` holds little-endian 64-bit limbs.

**Invariant.** *No `BigUint` has a zero top limb.* `from_u64` builds an empty
or a one-limb nonzero vector. `mul_add` multiplies by a nonzero factor, which
keeps a nonzero top limb nonzero, and appends the carry only when it is
nonzero. `add_u128` appends a limb only while a carry remains, and the last
limb it writes is that remaining carry. `sub_one`, `mul` and `shr` (when it
shifts by a fraction of a limb) end with `trim`; `shr` by whole limbs keeps
the original top limb.

**Lemma 3.1.** *Each routine computes the function its name says:*

| Routine | Result | Why no intermediate overflows |
|---|---|---|
| `mul_add(m, a)` | $x \cdot m + a$ | limb$\cdot m$ + carry $\le (2^{64}-1)^2 + 2^{64} - 1 < 2^{128}$ |
| `from_digits(d)` | value of the base-58 numeral $d$ | Horner over chunks of at most 10 digits; a chunk is below $58^{10} < 2^{64}$ |
| `add_u128(v)` | $x + v$ | limb + 64 bits of carry $< 2^{65}$ |
| `sub_one()` | $x - 1$, for $x \ge 1$ | borrow propagates until a nonzero limb |
| `mul(y)` | $x \cdot y$ | `out[i+j]` + limb$\cdot$limb + carry $\le 2^{128} - 1$ |
| `bit_len()` | $\min\{b : x < 2^b\}$ | uses the invariant |
| `shr(b)` | $\lfloor x / 2^b \rfloor$ | limb shift, then a bit shift of 1 to 63 |
| `top_32_bits()` | $\lfloor x / 2^{\mathrm{bits} - 32} \rfloor$, for $x \ge 2^{31}$ | |
| `to_be_bytes()` | $\mathrm{bytes}(x)$ | uses the invariant |
| `cmp` | order of the integers | uses the invariant: more limbs means larger |

*Proof.* Each is the schoolbook algorithm; the loop invariant in every case
is "the limbs written so far, plus the carry at its position, equal the
partial result", and the last column shows the carry fits. For `mul`, row $i$
adds $x_i \cdot y \cdot 2^{64 i}$ to `out`, and the slot `out[i + len(y)]` it
finally writes has not been written before. $\square$

The unit tests compare every routine with native `u128` arithmetic and with
repeated multiplication beyond 128 bits.

## 4. Enclosures of $58^K$

A `Pow58 { a, err, e }` is a *valid enclosure of $P$* if
$a \cdot 2^e \le P \le (a + \mathit{err}) \cdot 2^e$ and $a \ge 1$. It is
*exact* if $\mathit{err} = 0$ and $e = 0$, and then $a = P$.

**Invariant E.** *If $\mathit{err} = 0$ then $e = 0$.* So an enclosure is
exact as soon as its error is zero. Every enclosure the code builds satisfies
E: the starting values 1 and 58 have $e = 0$, and each step below either
drops no bits, leaving $e$ the sum or double of exponents that are zero, or
drops bits and sets an error of at least 1.

**Invariant W.** For a precision $w$: *if $\mathit{err} > 0$ then $a$ has
exactly $w$ bits.*

**Lemma 4.1 (steps).** *Let $w \ge 64$. Starting from a valid enclosure that
satisfies W:*

- *`square(w)`, if it returns `Some`, leaves a valid enclosure of $P^2$
  satisfying W;*
- *`times_58(w)`, if it returns `Some`, leaves a valid enclosure of $58 P$
  satisfying W;*
- *`truncated(w)` returns a valid enclosure of $P$ with $a$ of at most $w$
  bits;*
- *`times(other, w)`, if it returns `Some`, is a valid enclosure of the
  product of the two enclosed values, with $a$ of at most $w$ bits.*

*In each case the lower bound holds because the code only drops low bits. If
the input is exact and the result fits in $w$ bits, the result is exact.*

*Proof.* Write $2^{\mathit{sh}}$ for the dropped factor and $a'$ for the new
mantissa, so the exact product is $a' 2^{\mathit{sh}} + r$ with
$0 \le r < 2^{\mathit{sh}}$.

*`square`.* If $a^2$ fits in $w$ bits then $\mathit{err} = 0$ by W (a $w$-bit
$a$ has a square of at least $2w - 1 > w$ bits), and the result is exact.
Otherwise, if $\mathit{err} = 0$, the upper bound is
$a^2 < (a' + 1) 2^{\mathit{sh}}$, and the code sets the error to 1. If
$\mathit{err} > 0$, $a$ has $w$ bits, so $\mathit{sh} \in \{w-1, w\}$. The
code returns `None` unless $\mathit{err} < 2^{90}$ and
$\mathit{err}^2 < 2^{w-1} \le 2^{\mathit{sh}}$. With $a_{32}$ the top 32 bits
of $a$, $a < (a_{32}+1) 2^{w-32}$, so

$$(a + \mathit{err})^2 < (a'+1)\,2^{\mathit{sh}} + (a_{32}+1)\,\mathit{err}\,2^{w-31} + 2^{\mathit{sh}}
\le \Bigl(a' + \Bigl\lfloor \tfrac{(a_{32}+1)\,\mathit{err}}{2^{\mathit{sh}-w+31}} \Bigr\rfloor + 3 \Bigr) 2^{\mathit{sh}},$$

which is the code's new error. The product $(a_{32}+1)\,\mathit{err}$ is
below $2^{122}$ and the shift is 30 or 31. The new $a$ has exactly $w$ bits.

*`times_58`.* Same argument with $58 a$ and
$58 (a + \mathit{err}) < (a' + 1) 2^{\mathit{sh}} + 58\,\mathit{err}
\le (a' + \lfloor 58\,\mathit{err} / 2^{\mathit{sh}} \rfloor + 2)\, 2^{\mathit{sh}}$.

*`truncated`.* $a + \mathit{err} < (a' + 1) 2^{\mathit{sh}} + \mathit{err}
\le (a' + \lfloor \mathit{err} / 2^{\mathit{sh}} \rfloor + 2)\, 2^{\mathit{sh}}$.

*`times`.* $(a + e_a)(b + e_b) = ab + (a e_b + b e_a + e_a e_b)$. By
construction `upper_bound(x)` returns $(u, s)$ with $x \le u \cdot 2^s$, and
`scaled_error(u, s, e, sh)` returns `None` or an integer at least
$\lceil u \cdot 2^s \cdot e / 2^{\mathit{sh}} \rceil$: zero if the product is
zero; the exact value if it shifts left, having checked that no bit is lost;
the floor plus one if it shifts right. So the sum of the three terms bounds
the bracket divided by $2^{\mathit{sh}}$, and one more unit covers $r$ when
$\mathit{sh} > 0$. If both inputs have zero error the code uses exactly
$[\mathit{sh} > 0]$. $\square$

**Lemma 4.2 (`pow58`).** *For $w \ge 64$ a multiple of 64, `pow58(K, w)`
returns `None` or a valid enclosure of $58^K$; it returns the exact power if
$58^K$ fits in $w$ bits; and for $w \ge 192$ it never returns `None`.*

*Proof.* The loop is left-to-right binary exponentiation from the exact
enclosure of 58, so by Lemma 4.1 every state is a valid enclosure of
$58^{k'}$ for the binary prefix $k'$ of $K$, and W holds throughout. While
the value fits it stays exact, and `square` and `times_58` return `None` only
with a nonzero error. That the error stays below $11 K < 2^{68}$, so that the
two checks in `square` pass for $w \ge 192$, is Lemma 1 of `COMPLEXITY.md`.
$\square$

**Lemma 4.3 (`pow58_from_table`).** *For $64 \le w \le 1024$ a multiple of
64, `pow58_from_table(K, w)` returns `None` or a valid enclosure of $58^K$,
and returns the exact power if $58^K$ fits in $w$ bits.*

*Proof.* Entry $i$ of `power_table` is obtained from the exact 58 by $i$
calls of `square(1152)`, so it is a valid enclosure of $58^{2^i}$ satisfying
W at 1152 bits. (The `expect` there cannot fail, by Lemma 4.2.) An entry with
nonzero error therefore has $1152 > w$ bits, so `truncated(w)` applies and
gives a valid enclosure with at most $w$ bits. The result is the `times`
product of the entries for the set bits of $K$, whose exponents sum to $K$.
If $58^K$ fits in $w$ bits, so does every $58^{2^i}$ involved and every
partial product, so everything stays exact. $\square$

## 5. One attempt

**Lemma 5.1 (`exact`).** *For digits $d$ with value $Q$ and $K$ unknown
symbols, `exact(d, K, t)` returns $O^*$ for
$\mathit{lo} = Q \cdot 58^K$, $\mathit{hi} = (Q+1) \cdot 58^K - 1$.*

*Proof.* `lo` starts as $Q$ and is multiplied by powers of 58 with exponents
summing to $K$. `hi` starts as $Q$ and keeps the invariant
$\mathit{hi}_j = (Q+1) \cdot 58^j - 1$, since
$((Q+1)\,58^j - 1) \cdot 58^s + 58^s - 1 = (Q+1)\,58^{j+s} - 1$. The three
branches then are the definition of $O^*$ on $\mathrm{bytes}(\mathit{lo})$ and
$\mathrm{bytes}(\mathit{hi})$; for an empty $d$ both are zero. $\square$

**Lemma 5.2 (`attempt` is sound).** *Let $d$ be the $m' \ge 1$ digits after
the zero run and $K$ the unknown symbols, with $\mathit{lo}, \mathit{hi}, O^*$
as above. Let $1 \le s \le m'$, and let `power` be a valid enclosure of
$58^{K_s}$ with $K_s = K + m' - s$. If
`attempt(d[..s], power, t, s == m')` returns `Some(o)`, then $o = O^*$.*

*Proof.* Let $Q_s \ge 1$ be the value of $d[..s]$,
$\mathit{lo}_s = Q_s 58^{K_s}$ and $\mathit{hi}_s = (Q_s + 1) 58^{K_s} - 1$.
Then $[\mathit{lo}, \mathit{hi}] \subseteq [\mathit{lo}_s, \mathit{hi}_s]$,
with equality when $s = m'$. From the enclosure, with $A$ = `a`:

$$L = Q_s A\,2^e \le \mathit{lo}_s, \qquad \mathit{hi}_s \le (Q_s+1)(A + \mathit{err})\,2^e - 1 = H .$$

The code holds $L$ and $H$ as mantissas: $L$ = `outer_lo` $\cdot 2^e$ and
$H$ = `outer_hi` $\cdot 2^e + (2^e - 1)$. Both mantissas are at least 1, so
the bit length of each number is that of its mantissa plus $e$, and
`byte_len` is $\beta$.

*First branch,* $\beta(L) = \beta(H) = B$. By Lemma 2.4 every integer of
$[L, H]$, in particular $\mathit{lo}$ and $\mathit{hi}$, has $\beta = B$.

- If $t > B$ the code returns `TooShort { B }`, which is $O^*$.
- Otherwise $\tau_t(Y) = \lfloor Y / 2^{\mathit{shift}} \rfloor$ with
  $\mathit{shift} = 8 (B - t)$. When $\mathit{shift} \ge e$, shifting $L$ and
  $H$ right by $\mathit{shift}$ is shifting their mantissas by
  $\mathit{shift} - e$. If the results are equal,
  $\tau_t(L) = \tau_t(H)$, so by Lemma 2.4
  $\tau_t(\mathit{lo}) = \tau_t(\mathit{hi})$ equals that value, which has
  exactly $t$ bytes because $L$ has $B$ bytes. The code returns
  `Determined { B, top }`, which is $O^*$.

*If $s < m'$* the code returns `None` from here.

*Second branch,* $s = m'$, so $\mathit{lo}_s = \mathit{lo}$ and
$\mathit{hi}_s = \mathit{hi}$. The inner bounds are

$$H' = (Q+1) A\,2^e - 1 \le \mathit{hi}, \qquad \mathit{lo} \le Q (A + \mathit{err})\,2^e = L',$$

held as `inner_hi` $\cdot 2^e + (2^e - 1)$ and `inner_lo` $\cdot 2^e$.

- The code continues only if $\beta(H') = \beta(H)$. Then
  $\beta(\mathit{hi}) = \beta(H) =: B_h$, because
  $H' \le \mathit{hi} \le H$.
- If $t > B_h$ it returns `TooShort { B_h }`, which is $O^*$.
- If $\beta(L') < B_h$ then
  $\beta(\mathit{lo}) \le \beta(L') < \beta(\mathit{hi})$ and $t \le B_h$, so
  $O^*$ is `Ambiguous`, which is returned.
- If $\beta(L') = B_h$, let $v = \min(t, B_h - \lceil e/8 \rceil)$. The code
  returns `Ambiguous` only if $v \ge 1$ and
  $\tau_v(L') < \tau_v(H')$; the shift $8 (B_h - v) - e$ it applies to the
  mantissas is non-negative by the choice of $v$. Suppose $O^*$ were
  `Determined`. Then $\beta(\mathit{lo}) = B_h$ and
  $\tau_v(\mathit{lo}) = \tau_v(\mathit{hi})$ by Lemma 2.4. But
  $\mathit{lo} \le L'$ and $H' \le \mathit{hi}$, all four with $\beta = B_h$,
  give $\tau_v(\mathit{lo}) \le \tau_v(L') < \tau_v(H') \le \tau_v(\mathit{hi})$,
  a contradiction. $O^*$ is not `TooShort` either, so it is `Ambiguous`.

Every other path returns `None`. $\square$

**Lemma 5.3 (an exact attempt on the whole prefix decides).** *If $s = m'$
and `power` is exact, `attempt` returns `Some`.*

*Proof.* Then $L = L' = \mathit{lo}$ and $H = H' = \mathit{hi}$, and $e = 0$.
If the first branch does not return, either the lengths differ, and the
second branch returns `TooShort` or, since $\beta(L') < B_h$, `Ambiguous`; or
they are equal with $1 \le t \le B_h$ and
$\tau_t(\mathit{lo}) \ne \tau_t(\mathit{hi})$, and then $v = t$ and the final
comparison is strict. ($t = 0$ with equal lengths returns in the first
branch.) $\square$

## 6. The loop

**Lemma 6.1 (`resolve`).** *Let $d$ be the digits after the zero run of a
prefix all of whose symbols are valid, and $K$ the unknown symbols.*

1. *For any `tuning` whose first attempt uses at least one symbol and at
   least one bit of slack: if `resolve(d, K, t, tuning)` returns, it returns
   `Ok(O*)`.*
2. *For `Tuning::DEFAULT`, which is what the public functions pass, it
   returns.*

*Proof of 1.* If $d$ is empty the caller guarantees $K = 0$, and the result
is `exact(&[], 0, t)`, which is $O^*$ by Lemma 5.1. Otherwise the symbol
count starts at 1 or more and only grows, so every iteration has
$1 \le s \le m'$, and `next_precision` returns a multiple of 64 that is at
least 64. Each iteration either returns `exact` on all of $d$ (Lemma 5.1), or
returns the `Some` of an `attempt` on $d[..s]$ and a power for $K + m' - s$
unknown symbols that is a valid enclosure by Lemmas 4.2 and 4.3 (Lemma 5.2),
or continues. `Digits::first` converts symbols in order and fails only on an
invalid one, of which there is none.

*Proof of 2.* With the default tuning the first attempt uses at least 4
symbols and 192 bits. The symbols used double until they reach $m'$, which
takes finitely many iterations. The precision at least doubles per iteration
until it reaches the largest multiple of 64 a `usize` holds,
$w_{\max} = 2^{64} - 64$, and stays there. Consider the iterations with
$s = m'$, where the power is for exactly $K$ unknown symbols.

- *If $58^K$ fits in $w_{\max}$ bits:* some such iteration has a precision
  of at least its bit length. There the power is exact (Lemma 4.2, or 4.3 up
  to 1024 bits) and the attempt decides (Lemma 5.3).
- *Otherwise* $K > 2^{61}$. At precision $w_{\max}$, which the loop reaches,
  `exact_is_cheaper` compares $w_{\max}^2 \cdot \mathrm{bits}(K)$, at least
  $62 \cdot 2^{127}$, with $16 D^2 < 2^{132}$ for the total digit count
  $D < 2^{64}$. It holds, so the loop ends in `exact`.

No iteration is stuck before that: from 192 bits up `pow58` always returns a
power, and a `None` from the table path or an undecided attempt only moves on
to the next iteration. $\square$

A tuning that forbids the exact computation terminates only while $58^K$
fits a `usize` precision. Such tunings exist in the unit tests alone, on small
inputs.

Termination is meant mathematically. For a `total_len` no real string can
have, the exact computation would need more memory than exists; the function
then aborts or runs for an unreasonable time, but does not return a wrong
answer.

**No panics.** On the paths above: indices passed to `Digits::first` are at
most its length; the sum `digits.len() + unknown` is the total length minus
the zero run; the index into `TABLES` is $w/64 - 1$ for a multiple $w$ of 64
between 64 and 1024, hence 0 to 15; the exponent $e$ is at most the bit
length of $58^K$, below $6 \cdot 2^{64}$, so doubling it in `u128` does not
overflow; `sub_one` is applied to $(Q+1)(A + \mathit{err})$ and
$(Q+1) A$, both at least 2; `top_32_bits` is applied to numbers of at least
64 bits (`square`, by W) or more than 32 (`upper_bound`); the values cast to
`usize` are a byte length equal to $\beta$ of an actual completion, which is
at most `total_len`, or a shift of at most the bit length of a mantissa plus
8; the `u128` products are bounded as shown in Lemma 4.1. The `unreachable!`
in `decoded_len` needs `TooShort` with $t = 0$, which requires
$0 > \beta(\mathit{hi})$.

## 7. The public functions

**Theorem 1 (`first_bytes`).** *`first_bytes(p, M, n)` returns exactly what
Section 1 specifies.*

*Proof.* `validate` returns the errors of items 1 and 2 in that order, and
otherwise $p$ is valid with $|p| \le M$; then `first_bytes_lazy` runs.

- If $n \le z$ it returns $n$ zero bytes. By Lemma 2.1 that is item 4, and
  item 3 does not apply because $\Lambda \ge z \ge n$.
- If $m' = 0$ and $K \ge 1$ it returns `OutOfRange` with $M$ when $n > M$ and
  `None` otherwise, which is items 3 and 5 by Lemma 2.2.
- Otherwise it calls `resolve` with $t = n - z \ge 1$, which returns $O^*$ by
  Lemma 6.1, and maps `TooShort { max_len }` to `OutOfRange` with
  $z + \mathit{max\_len}$, `Determined` to $0^z \Vert \mathit{top}$, and
  `Ambiguous` to `None`. By Lemma 2.5 these are items 3, 4 and 5. $\square$

**Corollary (monotonicity).** *If `first_bytes(p, M, n)` is `Ok(Some(b))` and
$p'$ is a valid extension of $p$ with $|p'| \le M$, then
`first_bytes(p', M, n)` is `Ok(Some(b))`.* Indeed
$\emptyset \ne C(p', M) \subseteq C(p, M)$. $\square$

**Theorem 2 (`decoded_len`).** *`decoded_len(p, M)` returns exactly what
Section 1 specifies.*

*Proof.* After `validate`: if $m' = 0$ and $K \ge 1$ it returns `Some(M)`
exactly when $K = 1$, which is Lemma 2.2. Otherwise it calls `resolve` with
$t = 0$. Then $O^*$ is `Determined { len }` exactly when
$\beta(\mathit{lo}) = \beta(\mathit{hi}) = \mathit{len}$, because
$\tau_0 = 0$ always, and `Ambiguous` otherwise; by Lemma 2.5 that is the
specification. $\square$

**Theorem 3 (`symbols_needed`).** *`symbols_needed(s, n)` returns exactly
what Section 1 specifies.*

*Proof.* The first call returns the specified error, if any. Otherwise $s$ is
valid, hence ASCII, so every `s[..m]` is a valid prefix on a character
boundary. Since $C(s, |s|) = \{s\}$ and no error was returned, the predicate
"`first_bytes(s[..m], |s|, n)` is `Some`" holds at $m = |s|$, and it is
monotone in $m$ by the corollary. No probe returns an error: its prefix is
valid, and $\Lambda(s[..m], |s|) \ge |\mathrm{decode}(s)| \ge n$. On valid
input the probes' `first_bytes_lazy` equals `first_bytes` (Theorem 4). The
loop is the standard binary search for the least true point of a monotone
predicate on $[0, |s|]$. $\square$

**Theorem 4 (`first_bytes_lazy`).** *Let $|p| \le M$.*

1. *If $p$ is valid, `first_bytes_lazy(p, M, n)` =
   `first_bytes(p, M, n)`.*
2. *If it returns `Err(InvalidSymbol { index, byte })`, then `p[index]` is
   that byte and is not in the alphabet.*
3. *If it returns anything else, then `first_bytes(p', M, n)` returns the
   same for every valid $p'$ of the same length that has the same number of
   leading `1`s as $p$ and the same symbol at every position the call
   converted to a digit.*

*Proof.* (1) is the definition of `first_bytes`. (2) `Digits::first` is the
only source of that error and reports the byte it read at that position. (3)
The call reads $p$ only through the count of leading `1`s and through
`Digits::first`; on $p'$ it therefore takes the same path and returns the
same value, and that value is `first_bytes(p', M, n)` by (1). $\square$

Part 3 is the precise meaning of "symbols that are not looked at are not
validated": the answer is the one a valid string agreeing on the examined
symbols would give.

## 8. What the tests add

The proof and the tests cover each other's blind spots: the proof is
independent of inputs but could misread the code, and the tests run the real
code but only on the inputs they try.

- Every string of up to 3 symbols, every prefix of it and every $n$ is
  compared with the definition evaluated by brute force over all completions.
- Random and boundary strings are compared with the `bs58` crate, and every
  `None` is backed by two real completions that disagree.
- The truncated attempts are compared with `exact` under schedules that force
  the coarsest precision, with and without the power table.
- The enclosures of $58^K$ are compared with exact powers.
