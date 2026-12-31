//! Checks on block times as the writer receives them.
//!
//! Every chunk carries the time of its blocks, and consumers search chunks by it, so a wrong
//! block time is wrong data even when the rest of the block is right. Two checks run on each
//! block before it is added to a chunk:
//!
//! - **Order:** a block's time must not be earlier than its parent's (the block received just
//!   before it) by more than the network's allowance, and a block with no time (absent or 0)
//!   must not follow one that had a time. Equal times are fine.
//! - **Wall clock:** while the writer follows the head of its source, a block's time must be
//!   within a tolerance of the writer's clock: at most `max_lag` behind it and `max_lead`
//!   ahead. It never applies while history is written.
//!
//! An anomaly is logged at error level and counted in `sqd_writer_block_time_anomalies_total`;
//! by default the block is written anyway: a source whose clock is off must not stall the
//! writer. With `--block-time-strict`, an anomaly from a check in `full` mode ends the process
//! with an error before the block is written.
//!
//! Block times are compared in milliseconds: `Block::timestamp` returns Unix milliseconds for
//! every network kind (EVM, Solana and Bitcoin sources send seconds, which it converts; Tron and
//! both Hyperliquid kinds send milliseconds).
//!
//! ## Following the head
//!
//! The source does not report its head, so the writer judges from the pace of what it receives:
//! it follows the head when the chain time it receives advances about as fast as the time it
//! spends waiting for blocks (a pace from [`MIN_PACE`] to [`MAX_PACE`]; below that it keeps its
//! last verdict), measured over a window of `head_window` of waiting, with no single wait taking
//! more than half of it. A source at its head cannot deliver chain time faster
//! than the chain makes it, while one serving history must, or it would never catch up. The pace
//! is the same whatever the offset of the source's clock, so a source that shifts every block by
//! the same amount cannot hide behind it, and the wait excludes the writer's own work (encoding,
//! uploads). The longest-wait bound keeps a pause in the middle of history (an outage, a slow
//! source) from passing for a quiet head. A lagging source that catches up slower than
//! [`MAX_PACE`] looks the same as a source at the head, so its lag is checked against the
//! tolerance. A chain whose blocks come further apart than half the
//! window (Bitcoin) or a source that delivers in batches that far apart never counts as
//! following, so the wall clock check does not run there; `sqd_writer_following_head` shows when
//! it does.

use std::{collections::VecDeque, time::Duration};

use clap::ValueEnum;

use crate::{cli::NetworkKind, metrics};

/// The fastest pace, in chain time received per unit of time spent waiting, at which the writer
/// still counts as following the head. At the head it stays close to 1; it goes above while a
/// lagging source catches up, and far above while history is written.
pub const MAX_PACE: f64 = 1.25;

/// Below this pace the writer keeps its last verdict on following the head. A pace this slow (or
/// negative) means the source is falling behind or its block times jumped back: neither tells
/// whether it is at the head, so a writer at the head stays there and catches a clock moved
/// back at once, and one writing history does not start comparing it with the wall clock.
pub const MIN_PACE: f64 = 0.5;

/// The least wait between two points kept to measure the pace. Bounds the memory to about one
/// point per second of the window.
const POINT_SPACING: Duration = Duration::from_secs(1);

/// The least time between two logs of the same anomaly kind; the ones between are counted, and
/// their number is in the next log.
const LOG_INTERVAL: Duration = Duration::from_secs(60);

#[derive(ValueEnum, Clone, Copy, Debug, PartialEq, Eq)]
pub enum CheckMode {
    /// Log and count an anomaly; with `--block-time-strict`, end the process before writing the
    /// block
    Full,
    /// Log and count an anomaly, never stop
    FlagOnly,
    /// Do not check
    Off
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Config {
    pub strict: bool,
    pub order: CheckMode,
    /// How far a block's time may be earlier than its parent's, in milliseconds
    pub max_step_back_ms: i64,
    pub wall_clock: CheckMode,
    /// How far a block's time may be behind the writer's clock while it follows the head, in
    /// milliseconds
    pub max_lag_ms: i64,
    /// How far a block's time may be ahead of the writer's clock while it follows the head, in
    /// milliseconds
    pub max_lead_ms: i64,
    pub head_window: Duration
}

pub const DEFAULT_MAX_LAG_SECS: u64 = 20 * 60;
pub const DEFAULT_MAX_LEAD_SECS: u64 = 5 * 60;
pub const DEFAULT_HEAD_WINDOW_SECS: u64 = 15 * 60;

/// Per network kind: the order check mode, the allowed step back in seconds, the wall clock
/// check mode
pub fn kind_defaults(kind: &NetworkKind) -> (CheckMode, u64, CheckMode) {
    match kind {
        NetworkKind::Evm | NetworkKind::Tron | NetworkKind::HyperliquidFills | NetworkKind::HyperliquidReplicaCmds => {
            (CheckMode::Full, 0, CheckMode::Full)
        }
        // the recorded block time is an estimate from validator votes and can step back by
        // seconds
        NetworkKind::Solana => (CheckMode::FlagOnly, 60, CheckMode::Full),
        // consensus only bounds a block time by the median of the 11 before it and by 2 h ahead
        // of the node's clock: it can step back by more than an hour and be hours off the wall
        // clock
        NetworkKind::Bitcoin => (CheckMode::FlagOnly, 2 * 3600, CheckMode::Off)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Anomaly {
    /// The block's time is earlier than its parent's by more than the allowance
    StepBack {
        parent_number: u64,
        parent_time_ms: i64,
        time_ms: i64
    },
    /// The block has no time (absent or 0), and an earlier block had one
    MissingAfterKnown {
        last_known_number: u64,
        last_known_time_ms: i64
    },
    /// The block's time is ahead of the writer's clock by more than the tolerance
    AheadOfWallClock { time_ms: i64, wall_clock_ms: i64 },
    /// The block's time is behind the writer's clock by more than the tolerance
    BehindWallClock { time_ms: i64, wall_clock_ms: i64 }
}

impl Anomaly {
    /// The label value of the anomaly counter
    pub fn kind(&self) -> &'static str {
        match self {
            Anomaly::StepBack { .. } => "step_back",
            Anomaly::MissingAfterKnown { .. } => "missing_after_known",
            Anomaly::AheadOfWallClock { .. } => "ahead_of_wall_clock",
            Anomaly::BehindWallClock { .. } => "behind_wall_clock"
        }
    }

    fn index(&self) -> usize {
        match self {
            Anomaly::StepBack { .. } => 0,
            Anomaly::MissingAfterKnown { .. } => 1,
            Anomaly::AheadOfWallClock { .. } => 2,
            Anomaly::BehindWallClock { .. } => 3
        }
    }

    fn is_order(&self) -> bool {
        matches!(self, Anomaly::StepBack { .. } | Anomaly::MissingAfterKnown { .. })
    }
}

/// What the checks found on one block
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Verdict {
    pub anomalies: Vec<Anomaly>,
    /// Whether the writer followed the head when the block came
    pub following_head: bool,
    /// Whether an anomaly must stop the writer
    pub stop: bool
}

/// A point of the pace measurement: the total wait when a block came, and its time
#[derive(Debug)]
struct Point {
    waited: Duration,
    time_ms: i64,
    /// The longest wait for one block after this point, up to the next
    longest_wait: Duration
}

/// Whether the writer follows the head of its source; see the module docs
#[derive(Debug)]
struct HeadTracker {
    window: Duration,
    waited: Duration,
    points: VecDeque<Point>,
    following: bool
}

impl HeadTracker {
    fn new(window: Duration) -> Self {
        Self {
            window,
            waited: Duration::ZERO,
            points: VecDeque::new(),
            following: false
        }
    }

    /// Takes a block that came after `wait`, with its time if it has one, and tells whether the
    /// writer follows the head
    fn observe(&mut self, wait: Duration, time_ms: Option<i64>) -> bool {
        self.waited += wait;
        if let Some(last) = self.points.back_mut() {
            last.longest_wait = last.longest_wait.max(wait);
        }
        let Some(time_ms) = time_ms else {
            return false;
        };

        let due = self
            .points
            .back()
            .is_none_or(|last| self.waited - last.waited >= POINT_SPACING);
        if due {
            self.points.push_back(Point {
                waited: self.waited,
                time_ms,
                longest_wait: Duration::ZERO
            });
        }
        // keep the newest point at least one window back as the first
        while self.points.len() >= 2 && self.points[1].waited + self.window <= self.waited {
            self.points.pop_front();
        }

        let first = &self.points[0];
        let span = self.waited - first.waited;
        let longest_wait = self.points.iter().map(|p| p.longest_wait).max().unwrap_or_default();
        if span.is_zero() || span < self.window || longest_wait * 2 > span {
            self.following = false;
            return false;
        }
        let pace = time_ms.saturating_sub(first.time_ms) as f64 / span.as_millis() as f64;
        if pace > MAX_PACE {
            self.following = false;
        } else if pace >= MIN_PACE {
            self.following = true;
        }
        self.following
    }
}

pub struct BlockTimeChecks {
    config: Config,
    /// Number and time of the last block that had a time
    last_known: Option<(u64, i64)>,
    head: HeadTracker,
    /// Per anomaly kind: when it was last logged, and how many came since
    logged: [(Option<std::time::Instant>, u64); 4],
    /// Where the writer writes, for the logs
    context: String
}

impl BlockTimeChecks {
    pub fn new(config: Config, context: String) -> Self {
        Self {
            head: HeadTracker::new(config.head_window),
            config,
            last_known: None,
            logged: [(None, 0); 4],
            context
        }
    }

    /// Checks a block that came after `wait` for the source, at `wall_clock_ms` (Unix
    /// milliseconds). `time_ms` is the block's time, as `Block::timestamp` returns it.
    pub fn check(&mut self, number: u64, time_ms: Option<i64>, wait: Duration, wall_clock_ms: i64) -> Verdict {
        let time_ms = time_ms.filter(|&t| t != 0);
        let mut verdict = Verdict::default();

        if self.config.order != CheckMode::Off {
            match (self.last_known, time_ms) {
                (Some((last_number, last_time)), None) => verdict.anomalies.push(Anomaly::MissingAfterKnown {
                    last_known_number: last_number,
                    last_known_time_ms: last_time
                }),
                (Some((last_number, last_time)), Some(time))
                    if time < last_time.saturating_sub(self.config.max_step_back_ms) =>
                {
                    verdict.anomalies.push(Anomaly::StepBack {
                        parent_number: last_number,
                        parent_time_ms: last_time,
                        time_ms: time
                    })
                }
                _ => {}
            }
        }
        if let Some(time) = time_ms {
            self.last_known = Some((number, time));
        }

        verdict.following_head = self.head.observe(wait, time_ms);
        if self.config.wall_clock != CheckMode::Off && verdict.following_head {
            if let Some(time) = time_ms {
                let offset = time.saturating_sub(wall_clock_ms);
                if offset > self.config.max_lead_ms {
                    verdict.anomalies.push(Anomaly::AheadOfWallClock {
                        time_ms: time,
                        wall_clock_ms
                    });
                } else if offset < -self.config.max_lag_ms {
                    verdict.anomalies.push(Anomaly::BehindWallClock {
                        time_ms: time,
                        wall_clock_ms
                    });
                }
            }
        }

        verdict.stop = self.config.strict
            && verdict.anomalies.iter().any(|a| {
                let mode = if a.is_order() {
                    self.config.order
                } else {
                    self.config.wall_clock
                };
                mode == CheckMode::Full
            });
        verdict
    }

    /// Checks a block, reports what it found in the logs and metrics, and fails if an anomaly
    /// must stop the writer
    pub fn check_and_report(
        &mut self,
        number: u64,
        hash: &str,
        time_ms: Option<i64>,
        wait: Duration,
        wall_clock_ms: i64
    ) -> anyhow::Result<()> {
        let verdict = self.check(number, time_ms, wait, wall_clock_ms);
        metrics::FOLLOWING_HEAD.set(verdict.following_head as i64);
        for anomaly in &verdict.anomalies {
            metrics::block_time_anomaly(anomaly.kind());
            let (last_logged, unlogged) = &mut self.logged[anomaly.index()];
            if verdict.stop || last_logged.is_none_or(|at| at.elapsed() >= LOG_INTERVAL) {
                tracing::error!(
                    archive = self.context,
                    block = number,
                    hash,
                    block_time_ms = time_ms,
                    following_head = verdict.following_head,
                    unlogged_since_last = *unlogged,
                    "block time anomaly: {}",
                    describe(anomaly)
                );
                *last_logged = Some(std::time::Instant::now());
                *unlogged = 0;
            } else {
                *unlogged += 1;
            }
        }
        if verdict.stop {
            anyhow::bail!(
                "block {number} ({hash}): block time anomaly in strict mode: {}",
                verdict.anomalies.iter().map(describe).collect::<Vec<_>>().join("; ")
            );
        }
        Ok(())
    }
}

fn describe(anomaly: &Anomaly) -> String {
    match *anomaly {
        Anomaly::StepBack {
            parent_number,
            parent_time_ms,
            time_ms
        } => format!(
            "time {time_ms} ms is {} ms earlier than parent block {parent_number}'s {parent_time_ms} ms",
            parent_time_ms - time_ms
        ),
        Anomaly::MissingAfterKnown {
            last_known_number,
            last_known_time_ms
        } => format!("no time, while block {last_known_number} had {last_known_time_ms} ms"),
        Anomaly::AheadOfWallClock { time_ms, wall_clock_ms } => format!(
            "time {time_ms} ms is {} s ahead of the wall clock {wall_clock_ms} ms",
            (time_ms - wall_clock_ms) / 1000
        ),
        Anomaly::BehindWallClock { time_ms, wall_clock_ms } => format!(
            "time {time_ms} ms is {} s behind the wall clock {wall_clock_ms} ms",
            (wall_clock_ms - time_ms) / 1000
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SEC: i64 = 1000;
    const MIN: i64 = 60 * SEC;
    const T0: i64 = 1_767_000_000_000;

    fn config() -> Config {
        Config {
            strict: false,
            order: CheckMode::Full,
            max_step_back_ms: 0,
            wall_clock: CheckMode::Full,
            max_lag_ms: DEFAULT_MAX_LAG_SECS as i64 * SEC,
            max_lead_ms: DEFAULT_MAX_LEAD_SECS as i64 * SEC,
            head_window: Duration::from_secs(DEFAULT_HEAD_WINDOW_SECS)
        }
    }

    fn checks(config: Config) -> BlockTimeChecks {
        BlockTimeChecks::new(config, "test".into())
    }

    /// Feeds blocks `first..` each `step_ms` of chain time apart, each after `wait`, with the
    /// wall clock at `clock(block time)`; returns the verdicts
    fn feed(
        c: &mut BlockTimeChecks,
        first: u64,
        count: u64,
        start_ms: i64,
        step_ms: i64,
        wait: Duration,
        clock: impl Fn(i64) -> i64
    ) -> Vec<Verdict> {
        (0..count)
            .map(|i| {
                let t = start_ms + i as i64 * step_ms;
                c.check(first + i, Some(t), wait, clock(t))
            })
            .collect()
    }

    fn kinds(verdicts: &[Verdict]) -> Vec<&'static str> {
        verdicts
            .iter()
            .flat_map(|v| v.anomalies.iter().map(Anomaly::kind))
            .collect()
    }

    // --- order ---

    #[test]
    fn equal_and_rising_times_are_fine() {
        let mut c = checks(config());
        for (n, t) in [(1, T0), (2, T0), (3, T0 + 1), (4, T0 + 1)] {
            assert_eq!(c.check(n, Some(t), Duration::ZERO, T0).anomalies, vec![]);
        }
    }

    #[test]
    fn a_step_back_is_an_anomaly_and_the_next_block_compares_with_it() {
        let mut c = checks(config());
        c.check(1, Some(T0), Duration::ZERO, T0);
        let v = c.check(2, Some(T0 - 1), Duration::ZERO, T0);
        assert_eq!(
            v.anomalies,
            vec![Anomaly::StepBack {
                parent_number: 1,
                parent_time_ms: T0,
                time_ms: T0 - 1
            }]
        );
        assert!(!v.stop, "never stops unless strict");
        // a source whose clock moved back stays consistent with itself after the step
        assert_eq!(c.check(3, Some(T0), Duration::ZERO, T0).anomalies, vec![]);
    }

    #[test]
    fn a_step_back_within_the_allowance_is_fine() {
        let mut c = checks(Config {
            max_step_back_ms: 60 * SEC,
            ..config()
        });
        c.check(1, Some(T0), Duration::ZERO, T0);
        assert_eq!(c.check(2, Some(T0 - 60 * SEC), Duration::ZERO, T0).anomalies, vec![]);
        assert_eq!(
            kinds(&[c.check(3, Some(T0 - 121 * SEC), Duration::ZERO, T0)]),
            vec!["step_back"]
        );
    }

    #[test]
    fn no_time_after_a_known_time_is_an_anomaly_but_not_before() {
        let mut c = checks(config());
        // e.g. a genesis block with time 0, or early blocks the source has no time for
        assert_eq!(c.check(0, Some(0), Duration::ZERO, T0).anomalies, vec![]);
        assert_eq!(c.check(1, None, Duration::ZERO, T0).anomalies, vec![]);
        c.check(2, Some(T0), Duration::ZERO, T0);
        let missing = Anomaly::MissingAfterKnown {
            last_known_number: 2,
            last_known_time_ms: T0
        };
        assert_eq!(c.check(3, None, Duration::ZERO, T0).anomalies, vec![missing]);
        assert_eq!(c.check(4, Some(0), Duration::ZERO, T0).anomalies, vec![missing]);
        // the next known time is compared with the last known one
        assert_eq!(
            kinds(&[c.check(5, Some(T0 - 1), Duration::ZERO, T0)]),
            vec!["step_back"]
        );
    }

    #[test]
    fn order_check_off_finds_nothing() {
        let mut c = checks(Config {
            order: CheckMode::Off,
            ..config()
        });
        c.check(1, Some(T0), Duration::ZERO, T0);
        assert_eq!(c.check(2, Some(T0 - MIN), Duration::ZERO, T0).anomalies, vec![]);
        assert_eq!(c.check(3, None, Duration::ZERO, T0).anomalies, vec![]);
    }

    // --- strict ---

    #[test]
    fn strict_stops_on_a_full_mode_anomaly_only() {
        let step_back = |config: Config| {
            let mut c = checks(config);
            c.check(1, Some(T0), Duration::ZERO, T0);
            c.check(2, Some(T0 - 1), Duration::ZERO, T0)
        };
        assert!(!step_back(config()).stop);
        assert!(
            step_back(Config {
                strict: true,
                ..config()
            })
            .stop
        );
        let flag_only = step_back(Config {
            strict: true,
            order: CheckMode::FlagOnly,
            ..config()
        });
        assert!(!flag_only.stop, "flag-only never stops");
        assert_eq!(kinds(&[flag_only]), vec!["step_back"]);
    }

    #[test]
    fn strict_wall_clock_mode_is_separate_from_order_mode() {
        let window = Duration::from_secs(10);
        let ahead = |wall_clock: CheckMode| {
            let mut c = checks(Config {
                strict: true,
                wall_clock,
                head_window: window,
                ..config()
            });
            // following the head, 30 min ahead
            let v = feed(&mut c, 0, 30, T0, SEC, Duration::from_secs(1), |t| t - 30 * MIN);
            v.into_iter().last().unwrap()
        };
        let full = ahead(CheckMode::Full);
        assert!(full.stop);
        assert_eq!(kinds(&[full]), vec!["ahead_of_wall_clock"]);
        let flag_only = ahead(CheckMode::FlagOnly);
        assert!(flag_only.following_head && !flag_only.stop, "{flag_only:?}");
        assert_eq!(kinds(&[flag_only]), vec!["ahead_of_wall_clock"]);
        assert_eq!(kinds(&[ahead(CheckMode::Off)]), Vec::<&str>::new());
    }

    // --- following the head ---

    #[test]
    fn a_writer_at_the_head_follows_it_after_one_window() {
        let window = Duration::from_secs(60);
        let mut c = checks(Config {
            head_window: window,
            ..config()
        });
        // 400 ms blocks, each waited for
        let v = feed(&mut c, 0, 300, T0, 400, Duration::from_millis(400), |t| t + 2 * SEC);
        let first_following = v.iter().position(|v| v.following_head).expect("follows");
        assert_eq!(first_following, 150, "after 60 s of waiting");
        assert!(v[first_following..].iter().all(|v| v.following_head));
        assert_eq!(kinds(&v), Vec::<&str>::new(), "a small lag is fine");
    }

    #[test]
    fn a_writer_writing_history_never_follows_the_head() {
        let window = Duration::from_secs(60);
        let mut c = checks(Config {
            head_window: window,
            ..config()
        });
        // a year old, 400 ms blocks, 10 ms each: 40 times the chain's pace
        let year_ago = T0 - 365 * 24 * 60 * MIN;
        let v = feed(&mut c, 0, 50_000, year_ago, 400, Duration::from_millis(10), |_| T0);
        assert!(v.iter().all(|v| !v.following_head));
        assert_eq!(kinds(&v), Vec::<&str>::new());
    }

    #[test]
    fn a_pause_in_history_does_not_pass_for_a_quiet_head() {
        let window = Duration::from_secs(60);
        let mut c = checks(Config {
            head_window: window,
            ..config()
        });
        let year_ago = T0 - 365 * 24 * 60 * MIN;
        let mut v = feed(&mut c, 0, 10_000, year_ago, 400, Duration::from_millis(10), |_| T0);
        // the source pauses for 45 s or 5 min (an outage, a reconnect), then goes on as fast
        let pause = c.check(10_000, Some(year_ago + 10_000 * 400), Duration::from_secs(45), T0);
        v.push(pause);
        v.extend(feed(
            &mut c,
            10_001,
            10_000,
            year_ago + 10_001 * 400,
            400,
            Duration::from_millis(10),
            |_| T0
        ));
        v.push(c.check(20_001, Some(year_ago + 20_001 * 400), Duration::from_secs(300), T0));
        v.extend(feed(
            &mut c,
            20_002,
            10_000,
            year_ago + 20_002 * 400,
            400,
            Duration::from_millis(10),
            |_| T0
        ));
        assert!(v.iter().all(|v| !v.following_head));
        assert_eq!(kinds(&v), Vec::<&str>::new());
    }

    #[test]
    fn a_slow_chain_never_counts_as_following() {
        let window = Duration::from_secs(60);
        let mut c = checks(Config {
            head_window: window,
            ..config()
        });
        // 10 min blocks, each waited for: every wait is longer than half the window
        let v = feed(&mut c, 0, 20, T0, 10 * MIN, Duration::from_secs(600), |t| {
            t - 3 * 60 * MIN
        });
        assert!(v.iter().all(|v| !v.following_head));
        assert_eq!(kinds(&v), Vec::<&str>::new());
    }

    #[test]
    fn a_lagging_source_catching_up_is_not_following_until_it_is_back_at_the_pace() {
        let window = Duration::from_secs(60);
        let mut c = checks(Config {
            head_window: window,
            ..config()
        });
        // an hour behind, coming at 3x the chain's pace
        let start = T0 - 60 * MIN;
        let v = feed(&mut c, 0, 1000, start, 1000, Duration::from_millis(333), |t| {
            t + 60 * MIN
        });
        assert!(v.iter().all(|v| !v.following_head));
        assert_eq!(kinds(&v), Vec::<&str>::new());
    }

    #[test]
    fn a_source_catching_up_just_above_the_pace_bound_is_not_following() {
        let window = Duration::from_secs(60);
        let mut c = checks(Config {
            head_window: window,
            ..config()
        });
        // an hour behind, coming at 1.3 times the chain's pace
        let v = feed(&mut c, 0, 1000, T0 - 60 * MIN, 1300, Duration::from_secs(1), |t| {
            t + 60 * MIN
        });
        assert!(v.iter().all(|v| !v.following_head));
        assert_eq!(kinds(&v), Vec::<&str>::new());
    }

    #[test]
    fn a_backward_jump_in_history_does_not_make_it_follow() {
        let window = Duration::from_secs(60);
        let mut c = checks(Config {
            head_window: window,
            order: CheckMode::Off,
            ..config()
        });
        // a day behind, at 5 times the chain's pace; then the times jump 3 h back
        let start = T0 - 24 * 60 * MIN;
        let mut v = feed(&mut c, 0, 200, start, 5 * SEC, Duration::from_secs(1), |_| T0);
        v.extend(feed(
            &mut c,
            200,
            200,
            start + 200 * 5 * SEC - 180 * MIN,
            5 * SEC,
            Duration::from_secs(1),
            |_| T0
        ));
        assert!(v.iter().all(|v| !v.following_head));
        assert_eq!(kinds(&v), Vec::<&str>::new());
    }

    #[test]
    fn a_source_falling_behind_keeps_the_last_verdict() {
        let window = Duration::from_secs(30);
        let mut c = checks(Config {
            head_window: window,
            ..config()
        });
        let v = feed(&mut c, 0, 60, T0, SEC, Duration::from_secs(1), |t| t);
        assert!(v.last().unwrap().following_head);
        // the source slows to a third of the chain's pace: still at the head as far as the writer
        // can tell
        let v = feed(&mut c, 60, 60, T0 + 60 * SEC, SEC, Duration::from_secs(3), |t| t);
        assert!(v.iter().all(|v| v.following_head));
    }

    // --- wall clock ---

    /// A writer at the head (blocks 1 s apart, each waited for) whose source's clock is
    /// `offset_ms` off, behind the source by `lag_ms`; the verdicts once it follows the head
    fn at_head(offset_ms: i64, lag_ms: i64) -> Vec<Verdict> {
        let window = Duration::from_secs(30);
        let mut c = checks(Config {
            head_window: window,
            ..config()
        });
        let v = feed(&mut c, 0, 60, T0, SEC, Duration::from_secs(1), |t| {
            t - offset_ms + lag_ms
        });
        assert!(v[..30].iter().all(|v| !v.following_head));
        assert!(v[30..].iter().all(|v| v.following_head));
        v.into_iter().skip(30).collect()
    }

    #[test]
    fn a_shift_of_30_minutes_either_way_is_caught_at_the_head() {
        for offset in [-30 * MIN, 30 * MIN, -330 * MIN, -180 * MIN, 180 * MIN] {
            let expected = if offset > 0 {
                "ahead_of_wall_clock"
            } else {
                "behind_wall_clock"
            };
            let v = at_head(offset, 0);
            assert!(kinds(&v).iter().all(|k| *k == expected), "{offset}: {v:?}");
            assert_eq!(kinds(&v).len(), v.len(), "{offset}: every block");
        }
    }

    #[test]
    fn a_30_minute_shift_ahead_is_caught_behind_a_finality_lag() {
        // e.g. a source serving finalized blocks about 13 min behind the chain
        let v = at_head(30 * MIN, 13 * MIN);
        assert_eq!(kinds(&v).len(), v.len());
        assert!(kinds(&v).iter().all(|k| *k == "ahead_of_wall_clock"));
    }

    #[test]
    fn normal_lag_and_clock_skew_are_fine() {
        for (offset, lag) in [(0, 0), (0, 13 * MIN), (0, 19 * MIN), (4 * MIN, 0), (-MIN, 5 * SEC)] {
            assert_eq!(kinds(&at_head(offset, lag)), Vec::<&str>::new(), "{offset} {lag}");
        }
    }

    #[test]
    fn the_tolerance_bounds_are_inclusive() {
        assert_eq!(kinds(&at_head(5 * MIN, 0)), Vec::<&str>::new());
        assert_eq!(kinds(&at_head(0, 20 * MIN)), Vec::<&str>::new());
        assert!(!kinds(&at_head(5 * MIN + 1, 0)).is_empty());
        assert!(!kinds(&at_head(0, 20 * MIN + 1)).is_empty());
    }

    #[test]
    fn a_forward_jump_at_the_head_is_caught_once_the_window_has_passed_it() {
        let window = Duration::from_secs(30);
        let mut c = checks(Config {
            head_window: window,
            ..config()
        });
        let v = feed(&mut c, 0, 60, T0, SEC, Duration::from_secs(1), |t| t);
        assert!(v.last().unwrap().following_head);
        // from block 60 on, the source's clock is 3 h ahead
        let shifted = feed(
            &mut c,
            60,
            60,
            T0 + 60 * SEC + 180 * MIN,
            SEC,
            Duration::from_secs(1),
            |t| t - 180 * MIN
        );
        // the jump itself is too fast a pace, until it leaves the window
        assert!(shifted[..30]
            .iter()
            .all(|v| !v.following_head && v.anomalies.is_empty()));
        assert!(shifted[30..].iter().all(|v| v.following_head));
        assert_eq!(kinds(&shifted[30..]), vec!["ahead_of_wall_clock"; 30]);
    }

    #[test]
    fn a_backward_jump_at_the_head_is_caught_at_once() {
        let window = Duration::from_secs(30);
        let mut c = checks(Config {
            head_window: window,
            ..config()
        });
        feed(&mut c, 0, 60, T0, SEC, Duration::from_secs(1), |t| t);
        // from block 60 on, the source's clock is 5.5 h behind
        let shifted = feed(
            &mut c,
            60,
            10,
            T0 + 60 * SEC - 330 * MIN,
            SEC,
            Duration::from_secs(1),
            |t| t + 330 * MIN
        );
        assert_eq!(kinds(&shifted[..1]), vec!["step_back", "behind_wall_clock"]);
        assert!(kinds(&shifted[1..]).iter().all(|k| *k == "behind_wall_clock"));
        assert_eq!(kinds(&shifted[1..]).len(), 9);
    }

    #[test]
    fn a_block_with_no_time_is_not_compared_with_the_wall_clock() {
        let window = Duration::from_secs(30);
        let mut c = checks(Config {
            head_window: window,
            order: CheckMode::Off,
            ..config()
        });
        feed(&mut c, 0, 60, T0, SEC, Duration::from_secs(1), |t| t);
        let v = c.check(60, None, Duration::from_secs(1), T0 + 61 * SEC);
        assert_eq!(v.anomalies, vec![]);
    }

    #[test]
    fn kind_defaults_are_documented() {
        use NetworkKind::*;
        for kind in [Evm, Tron, HyperliquidFills, HyperliquidReplicaCmds] {
            assert_eq!(kind_defaults(&kind), (CheckMode::Full, 0, CheckMode::Full), "{kind:?}");
        }
        assert_eq!(kind_defaults(&Solana), (CheckMode::FlagOnly, 60, CheckMode::Full));
        assert_eq!(kind_defaults(&Bitcoin), (CheckMode::FlagOnly, 7200, CheckMode::Off));
    }
}
