# Cost of `first_bytes`

This note states what `first_bytes` costs and proves it. Costs are counted in
64-bit word operations.

## Summary

| Input | Cost |
|---|---|
| Random string, whole string supplied | expected $O(M + n^2 \log M)$ |
| Random string, prefix of $m$ symbols with a few to spare (Corollary 2) | expected $O(m + n^2 \log M)$ |
| Any input | worst case $O(m + M^2)$ |
| Random string, prefix shorter than that | worst-case bound only; cheap in practice (see "What is not proven") |

The $O(m)$ term is validating the supplied symbols. `first_bytes_lazy` drops
it: it converts and validates only the symbols an attempt uses, so for a
random string its expected cost is $O(z + n^2 \log M)$, where $z$ counts the
leading `1`s.

## Setting

A byte string of length $N$ is $z$ zero bytes followed by $N' = N - z$ bytes
whose first is nonzero. Its encoding is $z$ symbols `1` followed by the $D$
base-58 digits of the integer $X$ those $N'$ bytes spell, so $M = z + D$ and

$$256^{N'-1} \le X < 256^{N'}, \qquad 58^{D-1} \le X < 58^{D}.$$

The caller supplies the first $m$ symbols, the total length $M$ and a byte
count $n \le N$. Write $m' = m - z$ for the digits supplied after the zero
run and $t = n - z$ for the bytes wanted from $X$. If $t \le 0$ the answer is
zeros and costs $O(m)$; if $m' = 0 < M - m$ the answer is "undetermined" and
also costs $O(m)$. Assume $t \ge 1$ and $m' \ge 1$ from here on.

For $s \le m'$ let $Q$ be the value of the first $s$ digits and $K = D - s$.
Every string with those first $s$ digits and $D$ digits in total has

$$\mathit{lo} = Q \cdot 58^{K} \;\le\; X \;\le\; (Q+1) \cdot 58^{K} - 1 = \mathit{hi},$$

and both ends occur. Let $f(Y)$ be the pair (byte length of $Y$, top $t$
bytes of $Y$), ordered lexicographically. $f$ is non-decreasing in $Y$. Call
$c$ a *critical point* if $f(c-1) \ne f(c)$. Then all $Y \in [a, b]$ share
$f$ exactly when no critical point lies in $(a, b]$.

**Probability model.** $X$ is uniform on
$R = [256^{N'-1}, 256^{N'})$, which is what a uniformly random $N$-byte
string gives once its number of leading zero bytes is fixed.

## The algorithm

Attempt $j = 0, 1, 2, \dots$ uses

- $S_j = 2^j S_0$ symbols, where $S_0 = \lfloor 1.366\,t \rfloor + 4$, capped:
  $s_j = \min(S_j, m')$;
- precision $w_j$ bits, a multiple of 64, with $w_0 = 6 s_0 + 128$ rounded up
  and $w_{j+1} \ge 2 w_j$. Hence
  $6 s_j + 128 \cdot 2^j \le w_j \le 2^j (6 S_0 + 191)$.

An attempt computes an enclosure $A \cdot 2^e \le 58^K \le (A + \mathit{err}) \cdot 2^e$
with $A < 2^{w}$ (Lemma 1), and from it

$$L = Q A\, 2^e \le \mathit{lo} \le Q (A + \mathit{err})\, 2^e = L', \qquad
H' = (Q+1) A\, 2^e - 1 \le \mathit{hi} \le (Q+1)(A + \mathit{err})\, 2^e - 1 = H.$$

- If $f(L) = f(H)$: every completion of the $s$ digits shares $f$, so the
  bytes are determined (or all completions are shorter than $t$ bytes, an
  error). This holds whether or not $s = m'$.
- If $s = m'$, the byte lengths of $H'$ and $H$ agree and $f(L') < f(H')$: then
  $f(\mathit{lo}) \le f(L') < f(H') \le f(\mathit{hi})$, so the prefix does not determine
  the bytes.
- Otherwise the attempt is *undecided* and the next one runs.

Before an attempt, if $w_j^2 \cdot \lceil \log_2 (K+1) \rceil \ge 16 D^2$, the
algorithm instead computes $\mathit{lo}$ and $\mathit{hi}$ exactly and stops.

Correctness does not depend on the schedule: an attempt only answers when its
answer is forced, and the exact computation always answers.

## Lemma 1 (enclosure of $58^K$)

*For $w \ge 192$ and $K < 2^{64}$, `pow58` returns $A, \mathit{err}, e$ with
$A\,2^e \le 58^K \le (A + \mathit{err})\,2^e$, $\mathit{err} \le 11K$, and
$\rho := \mathit{err}/A \le 11 K \cdot 2^{-w}$ whenever $\mathit{err} > 0$.*

*Proof.* The routine is left-to-right binary exponentiation; after each
squaring or multiplication by 58 it drops the low $\mathit{sh}$ bits so that
$A$ keeps exactly $w$ bits (while the value still fits in $w$ bits it is kept
exactly, with $\mathit{err} = 0$, $e = 0$). The lower bound holds because
dropping bits only decreases. Put $u = 2^{-(w-1)}$, so $1/A \le u$.

*Multiplication by 58.* $58A = A' 2^{\mathit{sh}} + r$ with $r < 2^{\mathit{sh}}$, and
$\mathit{err}' = \lfloor 58\,\mathit{err} / 2^{\mathit{sh}} \rfloor + 2$. Then
$58 (A + \mathit{err}) < (A' + 1) 2^{\mathit{sh}} + 58\,\mathit{err} \le (A' + \mathit{err}') 2^{\mathit{sh}}$.
Since $2^{\mathit{sh}} > 58A/(A'+1)$, $\;\rho' \le \rho (1 + u) + 2u$.

*Squaring.* $A$ has exactly $w$ bits, so $\mathit{sh} \in \{w-1, w\}$. Let
$a_{32}$ be the top 32 bits of $A$, so $A < (a_{32}+1)\,2^{w-32} \le A (1 + 2^{-31})$.
The code requires $\mathit{err}^2 < 2^{w-1} \le 2^{\mathit{sh}}$ and sets
$\mathit{err}' = \lfloor (a_{32}+1)\,\mathit{err} / 2^{\mathit{sh}-w+31} \rfloor + 3$. Then

$$(A + \mathit{err})^2 = A^2 + 2A\,\mathit{err} + \mathit{err}^2
< (A'+1)\,2^{\mathit{sh}} + (a_{32}+1)\,\mathit{err}\,2^{w-31} + 2^{\mathit{sh}}
\le (A' + \mathit{err}')\,2^{\mathit{sh}}.$$

With $A^2 / 2^{\mathit{sh}} < A' + 1$ this gives
$\rho' \le 2 \rho (1 + 2^{-31})(1 + u) + 3u$.

*Together.* One exponent bit costs a squaring and at most one multiplication:
$\rho_{i+1} \le 2 \gamma \rho_i + 5.01\,u$ with
$\gamma = (1 + 2^{-31})(1+u)^2 \le 1 + 2^{-30}$. Over the $b \le 63$ bits below
the top one, with $2^b \le K$,

$$\rho \le 5.01\,u\,(2\gamma)^b \le 5.02\,u\,K \le 11 K \cdot 2^{-w}, \qquad
\mathit{err} = \rho A < 10.04\,K.$$

The requirement $\mathit{err}^2 < 2^{w-1}$ holds because
$(11 \cdot 2^{64})^2 < 2^{136} \le 2^{w-1}$. $\square$

The unit test `pow58_encloses_the_power` checks the enclosure and
$\mathit{err} \le 11K$ against exact powers for $K \le 420$.

## Lemma 1b (enclosure from the power table)

For $w \le 1024$ the code does not square. It keeps enclosures of
$58^{2^i}$, computed once at 1152 bits by the routine of Lemma 1 and cut down
to $w$ bits, and multiplies the entries for the set bits of $K$.

*For $w \le 1024$, `pow58_from_table` returns an enclosure with
$\mathit{err} \le 13\,p$, where $p$ is the number of set bits of $K$; hence
$\rho \le 13\,p \cdot 2^{-(w-1)}$.*

*Proof.* Put $u = 2^{-(w-1)}$. A table entry has relative error at most
$11 \cdot 2^{63} \cdot 2^{-1152}$ by Lemma 1; cutting it to $w$ bits rounds
its error up and adds one unit, so each entry has $\rho_e \le 2.01\,u$.
For a product, $(A + e_a)(B + e_b) = AB + (A e_b + B e_a + e_a e_b)$. The code
bounds $A$ and $B$ from their top 32 bits (exactly, if shorter), divides each
of the three terms by $2^{\mathit{sh}}$ rounding up, and adds one unit for
the bits dropped from $AB$. That gives
$\rho' \le (\rho_a + \rho_b + \rho_a \rho_b)(1 + 2^{-31})(1 + u) + 4u$.
Over $p \le 64$ entries, $\rho \le 6.01\,p\,u$ and
$\mathit{err} < 12.02\,p$. $\square$

Everything below uses Lemma 1 only through
$\rho \le 11 \cdot 2^{64} \cdot 2^{-w}$, which Lemma 1b satisfies with room
to spare, and through "at most $2 \log_2 (K+1)$ multiplications", which
becomes at most $p \le \log_2 (K+1) + 1$. Building the tables is a one-time
cost independent of the input. The unit test
`pow58_from_table_encloses_the_power` checks the enclosure and
$\mathit{err} \le 13p$ against exact powers and against repeated squaring.

## Lemma 2 (cost of an attempt)

*Attempt $j$ costs at most $4^j\,T_0$ with
$T_0 = c_1 (t + 1)^2 \log_2 (M + 2)$ for an absolute constant $c_1$. If the
exact computation replaces attempt $j$, it also costs at most $4^j T_0$.*

*Proof.* With $\ell = w_j / 64$ limbs: $Q$ from $s_j$ digits takes $O(s_j^2)$;
`pow58` makes at most $2 \log_2 (K+1)$ schoolbook multiplications of
$\ell$-limb numbers, $O(\ell^2 \log M)$; the four products of $Q$ or $Q+1$
with $A$ or $A + \mathit{err}$ take $O(s_j \ell)$; shifts and comparisons are
linear. Since $s_j \le 2^j S_0$, $\ell \le 2^j (S_0 + 32)$ and $S_0 = O(t+1)$,
the total is $O(4^j (t+1)^2 \log M)$. The exact computation costs $O(D^2)$ and
runs only when $16 D^2 \le w_j^2 \lceil \log_2 (K+1) \rceil$. $\square$

## Lemma 3 (an attempt is rarely undecided)

*An attempt with $s$ symbols and relative error $\rho$ is undecided with
probability at most $256^t\,(117 \cdot 58^{-s} + 9 \rho)$.*

*Proof.* If no critical point lies in $(L, H]$ then $f(L) = f(H)$ and the
attempt answers. So an undecided attempt has a critical point
$c \in (L, H]$, while $X \in [\mathit{lo}, \mathit{hi}] \subseteq [L, H]$.

*Which $c$.* Let $C$ be the multiples of $256^{N'-t}$ in
$[256^{N'-1}, 256^{N'}]$; these are exactly the critical points in that
range, and $|C| \le 256^t$. If $c < 256^{N'-1}$, then
$L < c < 256^{N'-1} \le X \le H$, so the critical point $256^{N'-1} \in C$ is
in $(L, H]$ too; likewise $256^{N'}$ if $c > 256^{N'}$. So some $c \in C$ lies
in $(L, H]$, and $|X - c| \le H - L$.

*How far.* $\mathit{lo} - L \le \rho\,\mathit{lo}$ and
$H - \mathit{hi} \le \rho\,(\mathit{hi} + 1)$ by the enclosure, and
$\mathit{hi} + 1 \le 2\,\mathit{lo} \le 2X$ because $Q \ge 1$. With
$W = 58^K = 58^{D-s} \le 58^{1-s} X$:

$$H - L \le (W - 1) + 4 \rho X < (58^{1-s} + 4\rho) \cdot 256^{N'} - 1.$$

*Count.* At most $2(H-L)+1$ integers are that close to a given $c$, and
$|R| = \tfrac{255}{256} \cdot 256^{N'}$, so the probability is at most

$$\frac{|C| \cdot 2\,(58^{1-s} + 4\rho) \cdot 256^{N'}}{|R|}
\le 256^t \left( 117 \cdot 58^{-s} + 9\rho \right). \qquad \square$$

## Theorem

*For $X$ uniform on $R$, $1 \le t \le N'$ and $m' \ge 1$, the expected cost of
`first_bytes` is at most*

$$c\,\bigl(m + (t+1)^2 \log_2 (M+2)\bigr) \;+\; c' \cdot \min\!\bigl(1,\; 117 \cdot 256^t \cdot 58^{-m'}\bigr) \cdot D^2$$

*for absolute constants $c, c'$. The worst case is $O(m + D^2)$.*

*Proof.* Parsing costs $O(m)$. Let $j^*$ be the first attempt with
$S_j \ge m'$ (it uses the whole prefix); earlier attempts are *probing*.

*Probing attempts.* Here $s_j = S_j = 2^j S_0$. Since
$S_0 > t \log_{58} 256 + 3$ and $S_0 \ge 5$,
$256^t \cdot 58^{-S_j} \le 58^{-3} \cdot 58^{-5(2^j - 1)}$. Since
$6 S_0 > 8t + 18$, $w_j \ge 8t + 146 \cdot 2^j$, so by Lemma 1
$256^t \cdot 9 \rho \le 99 \cdot 2^{64} \cdot 2^{-146 \cdot 2^j}$. By Lemma 3
attempt $j$ is undecided with probability

$$p_j \le 7 \cdot 10^{-4} \cdot 2^{-29 (2^j - 1)}.$$

Attempt $j \le j^*$ runs only if attempt $j-1$ was undecided, so by Lemma 2
attempts $0, \dots, j^*$ cost in expectation at most

$$T_0 \Bigl( 1 + \sum_{j \ge 1} p_{j-1}\, 4^j \Bigr) \le 1.003\, T_0 .$$

*After the whole prefix is in use.* If $6m' < 8t$ then
$117 \cdot 256^t \cdot 58^{-m'} > 1$ and the claim is the worst-case bound
below. Otherwise $w_j \ge 8t + 128 \cdot 2^j$ for $j \ge j^*$, and by Lemmas 1
and 3 attempt $j > j^*$ is reached with probability at most

$$\pi + 2^{71 - 128 \cdot 2^{j-1}}, \qquad \pi = 117 \cdot 256^t \cdot 58^{-m'} .$$

The second term contributes $\sum_j 2^{71 - 128 \cdot 2^{j-1}}\, 4^j\, T_0 < T_0$.
The first contributes at most $\pi$ times the total cost of all later
attempts and the exact computation, which is $O(D^2)$ by the worst case.

*Worst case.* Attempts run only while $w_j^2 \lceil \log_2 (K+1) \rceil < 16 D^2$.
Their `pow58` and product costs are $O(w_j^2 \log K)$ and at least quadruple
from one attempt to the next, so they sum to $O(D^2)$. Computing $Q$ costs
$O(s_j^2)$: geometric while $s_j$ doubles, and afterwards $O(m'^2)$ for each
of at most $\log_2 (D / m') + O(1)$ attempts, which is $O(D^2)$. The exact
computation is $O(D^2)$. $\square$

## Corollary 1 (whole string)

*With the whole string supplied ($m = M$), the expected cost is
$O(M + n^2 \log M)$.*

*Proof.* Here $m' = D$ and $58^{D} > X \ge 256^{N'-1}$, so
$\pi \le 117 \cdot 256^{\,t + 1 - N'}$. If $N' - t \ge 1 + \tfrac14 \log_2 D$,
then $\pi D^2 \le 117$. Otherwise $N' < t + 1 + \tfrac14 \log_2 D$, and
$D \le 1.37 N' + 1$ gives $D = O(t + 1)$, so $D^2 = O((t+1)^2)$. $\square$

This is the "given a base58 string and $n$" operation. The $M$ is one table
lookup per symbol; the arithmetic is $O(n^2 \log M)$.

## Corollary 2 (prefix with slack)

*If $m' \ge t \log_{58} 256 + 2 \log_{58} D + 2$, that is about
$1.366\,t + 0.34 \log_2 M + 2$ symbols after the zero run, the expected cost is
$O(m + n^2 \log M)$.*

*Proof.* Then $\pi \le 117 \cdot 58^{-2} D^{-2}$, so $\pi D^2 < 1$. $\square$

## What is not proven

For a prefix with fewer symbols than Corollary 2 asks for, including the
typical minimal one of about $1.366\,t + 1$ symbols and every prefix that is
too short to determine the bytes, the theorem only gives the worst case.

The reason is that Lemma 3 bounds "a critical point lies somewhere in
$(L, H]$", which is likely when the prefix is short. What actually stops such
an attempt from answering is narrower: a critical point within relative
distance $\rho$ of an *endpoint* of the prefix's interval. Endpoints are
multiples of $58^K$ and critical points are multiples of a power of two, so
how often they nearly coincide is a question about how well $58^K / 2^a$ is
approximated by rationals with small denominators. No elementary bound on that
is known to me, so none is claimed.

Empirically it does not happen: the unit test
`short_prefixes_of_typical_strings_stay_cheap` checks that on random
3000-byte strings every prefix shorter than $S_0$ is settled within two
attempts and without exact arithmetic.

## Measured

`cargo run --release --example scaling`, random strings, microseconds per
call (one core of a desktop machine):

| $M$ | $n$ | whole string | first $2n$ symbols |
|---|---|---|---|
| $10^3$ | 32 | 4.4 | 2.0 |
| $10^5$ | 32 | 102 | 3.6 |
| $10^7$ | 32 | 9957 | 5.1 |
| $10^7$ | 256 | 9578 | 44 |
| $10^7$ | 1024 | 10149 | 453 |
| $10^7$ | 4096 | 15673 | 5920 |

With the whole string the time is the linear validation pass (about 1 ns per
symbol). With a short prefix it grows with $\log M$ and, for large $n$,
quadratically in $n$. These figures predate the power table and
`first_bytes_lazy`.

At instruction-data sizes (`cargo run --release --example realistic`,
5600 symbols, microseconds per call):

| $n$ | `first_bytes`, whole string | `first_bytes_lazy`, whole string |
|---|---|---|
| 8 | 5.3 | 1.7 |
| 32 | 5.8 | 2.0 |
| 64 | 6.4 | 2.8 |

## Can it be $O(n \log n \log M)$?

In principle yes; this crate does not do it.

An attempt has three arithmetic parts, each on numbers of $O(n)$ bits. With
$\mathsf{M}(n)$ the cost of multiplying two $n$-bit integers:

1. $Q$ from $O(n)$ base-58 digits: divide-and-conquer radix conversion,
   $O(\mathsf{M}(n) \log n)$.
2. $58^K$ to $O(n)$ bits: at most $2 \log_2 K$ truncated multiplications,
   $O(\mathsf{M}(n) \log M)$. Lemma 1 is unaffected, since it only uses that
   each product is truncated downwards.
3. Four products, $O(\mathsf{M}(n))$.

Lemma 3 and the theorem's probability argument do not depend on how the
multiplications are done, so the expected cost becomes
$O(m + \mathsf{M}(n) \log M)$, using $\log n \le \log M$.

- With $\mathsf{M}(n) = O(n \log n)$ (Harvey and van der Hoeven, 2021) this is
  $O(n \log n \log M)$ exactly. That algorithm is not practical.
- With Schönhage–Strassen or a number-theoretic transform, which is what real
  libraries use, there is an extra $\log \log n$ factor.
- With Karatsuba, $O(n^{1.585} \log M)$.

The $\log M$ factor can also go: $58^K = \exp(K \ln 58)$, and both $\ln 58$
and $\exp$ can be computed to $n$ bits in $O(\mathsf{M}(n) \log n)$. That gives
$O(\mathsf{M}(n) \log n)$ for the arithmetic, with $M$ entering only as
$O(\log M)$ extra bits of precision.

Whether it is worth doing depends on $n$. Fast multiplication overtakes
schoolbook at a few dozen limbs for Karatsuba and at thousands of limbs for
transform methods. Below a few hundred bytes the present code is already
within a small factor of anything else; the table above shows the quadratic
term only becoming visible past $n \approx 1000$.
