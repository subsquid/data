//! Last-resort bound on the time the uploader may hold one chunk.
//!
//! Every network call of the uploader has its own timeout. This catches whatever those miss: a
//! wait no timeout covers, a wedged local disk, a deadlock. It runs on a plain OS thread, so a
//! stuck async runtime cannot stop it, and it acts only while a chunk is in hand: a writer idle
//! at the head of the chain is never stopped. When it trips, the process ends with an error;
//! the restart resumes after the last complete chunk.

use std::{
    sync::{Arc, Mutex},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH}
};

use crate::metrics;

struct Work {
    chunk: String,
    phase: String,
    started: Instant,
    deadline: Instant
}

pub struct Watchdog {
    floor: Duration,
    work: Mutex<Option<Work>>
}

/// What the watchdog found when it tripped
#[derive(Debug)]
pub struct Stall {
    pub chunk: String,
    pub phase: String,
    pub elapsed: Duration
}

fn unix_seconds(at: Instant) -> f64 {
    let now = Instant::now();
    let now_unix = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default();
    if at >= now {
        (now_unix + (at - now)).as_secs_f64()
    } else {
        now_unix.saturating_sub(now - at).as_secs_f64()
    }
}

impl Watchdog {
    /// `floor` is the least time a chunk is allowed, however small
    pub fn new(floor: Duration) -> Arc<Watchdog> {
        Arc::new(Watchdog {
            floor,
            work: Mutex::new(None)
        })
    }

    /// Starts the checking thread. `on_stall` runs once, on the first stall found.
    pub fn spawn(self: &Arc<Self>, on_stall: impl FnOnce(Stall) + Send + 'static) {
        let interval = (self.floor / 4).clamp(Duration::from_millis(100), Duration::from_secs(30));
        let watchdog = self.clone();
        std::thread::Builder::new()
            .name("watchdog".to_string())
            .spawn(move || loop {
                std::thread::sleep(interval);
                if let Some(stall) = watchdog.check(Instant::now()) {
                    on_stall(stall);
                    return;
                }
            })
            .expect("the watchdog thread starts");
    }

    /// Starts the clock for `chunk`; it has `floor` until [`Watchdog::extend`] says more
    pub fn take(&self, chunk: String) {
        let started = Instant::now();
        self.set(Some(Work {
            chunk,
            phase: "encode".to_string(),
            started,
            deadline: started + self.floor
        }));
    }

    /// Allows the current chunk `more` from now, if that ends later than its deadline
    pub fn extend(&self, more: Duration) {
        let mut work = self.work.lock().unwrap();
        if let Some(work) = work.as_mut() {
            work.deadline = work.deadline.max(Instant::now() + more);
            metrics::CURRENT_CHUNK_DEADLINE.set(unix_seconds(work.deadline));
        }
    }

    pub fn phase(&self, phase: String) {
        if let Some(work) = self.work.lock().unwrap().as_mut() {
            work.phase = phase;
        }
    }

    /// The current chunk is saved
    pub fn release(&self) {
        self.set(None);
    }

    fn set(&self, work: Option<Work>) {
        let mut slot = self.work.lock().unwrap();
        match &work {
            Some(w) => {
                metrics::CURRENT_CHUNK_START.set(unix_seconds(w.started));
                metrics::CURRENT_CHUNK_DEADLINE.set(unix_seconds(w.deadline));
            }
            None => {
                metrics::CURRENT_CHUNK_START.set(0.0);
                metrics::CURRENT_CHUNK_DEADLINE.set(0.0);
            }
        }
        *slot = work;
    }

    fn check(&self, now: Instant) -> Option<Stall> {
        let work = self.work.lock().unwrap();
        let work = work.as_ref()?;
        (now > work.deadline).then(|| Stall {
            chunk: work.chunk.clone(),
            phase: work.phase.clone(),
            elapsed: now - work.started
        })
    }
}

#[cfg(test)]
mod tests {
    use std::{sync::mpsc, time::Duration};

    use super::Watchdog;

    #[test]
    fn idle_never_trips() {
        let watchdog = Watchdog::new(Duration::from_millis(100));
        let (tx, rx) = mpsc::channel();
        watchdog.spawn(move |stall| tx.send(stall).unwrap());
        assert!(rx.recv_timeout(Duration::from_millis(600)).is_err());
    }

    #[test]
    fn trips_on_a_chunk_held_past_its_deadline() {
        let watchdog = Watchdog::new(Duration::from_millis(200));
        let (tx, rx) = mpsc::channel();
        watchdog.spawn(move |stall| tx.send(stall).unwrap());
        watchdog.take("0000000000/0000000001-0000000010-abc".to_string());
        watchdog.phase("upload blocks.parquet".to_string());
        let stall = rx.recv_timeout(Duration::from_secs(2)).expect("the watchdog trips");
        assert_eq!(stall.chunk, "0000000000/0000000001-0000000010-abc");
        assert_eq!(stall.phase, "upload blocks.parquet");
        assert!(stall.elapsed >= Duration::from_millis(200));
    }

    #[test]
    fn a_released_chunk_does_not_trip() {
        let watchdog = Watchdog::new(Duration::from_millis(200));
        let (tx, rx) = mpsc::channel();
        watchdog.spawn(move |stall| tx.send(stall).unwrap());
        watchdog.take("c".to_string());
        watchdog.release();
        assert!(rx.recv_timeout(Duration::from_millis(800)).is_err());
    }

    #[test]
    fn extend_moves_the_deadline_later_only() {
        let watchdog = Watchdog::new(Duration::from_millis(200));
        let (tx, rx) = mpsc::channel();
        watchdog.spawn(move |stall| tx.send(stall).unwrap());
        watchdog.take("c".to_string());
        watchdog.extend(Duration::from_millis(10)); // earlier than the floor: no change
        watchdog.extend(Duration::from_secs(1));
        assert!(
            rx.recv_timeout(Duration::from_millis(700)).is_err(),
            "tripped before the extended deadline"
        );
        assert!(rx.recv_timeout(Duration::from_secs(2)).is_ok(), "did not trip after it");
    }
}
