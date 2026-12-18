//! One process-wide pacer for every Kambi request (36 skins, 3 hosts).
//!
//! Why: on 2026-12-18 (fleet 0f6af1c) all 36 skins on all three Kambi hosts returned zero offers for every
//! cycle after a restart. One board cycle is 1 + ~29 requests, so a full pass is ~1,080 requests, and each
//! blocked skin kept retrying `group.json` on its own, which keeps a rate limit tripped.
//!
//! The gate slows down instead of working around the limit:
//!   - requests leave one at a time, at least `interval` apart, whatever the number of skins;
//!   - `Lane::Priority` (betrivers_az, betrivers_pa, ballybet) goes before `Lane::Secondary`, which keeps at least one
//!     slot in four;
//!   - HTTP 429/503 stops ALL Kambi requests for `Retry-After` or 30 s, 60 s, 120 s ... (max 600 s) and
//!     widens `interval`; sustained success narrows it back to the floor.

use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Lane {
    Priority,
    Secondary,
}

const MAX_INTERVAL_MS: f64 = 1_500.0;
const START_INTERVAL_MS: f64 = 350.0;
const MAX_COOLDOWN_S: u64 = 600;
/// While priority requests wait, the secondary lane still gets one slot in this many. Without it the priority skins,
/// which always have something to ask, left nothing for the other 33 (0 finished cycles in 30 min, 2026-12-18).
const SECONDARY_EVERY: u32 = 4;
const REFUSED_LIMIT: u32 = 15;
const MAX_REFUSED_S: u64 = 3_600;

#[derive(Debug)]
struct GateState {
    next_at: Instant,
    secondary_turn_at: Instant,
    cooldown_until: Option<Instant>,
    interval_ms: f64,
    floor_ms: f64,
    consecutive_blocks: u32,
    refused_in_a_row: u32,
    refusal_pauses: u32,
    ok_streak: u32,
    priority_waiting: usize,
    requests: u64,
    blocks: u64,
    last_block: String,
}

#[derive(Debug)]
pub struct KambiGate {
    inner: Mutex<GateState>,
}

#[derive(Debug, PartialEq)]
enum Slot {
    Go,
    Wait(Duration),
    Cooldown(Duration),
}

/// Keeps `priority_waiting` right even if the waiting future is dropped.
struct PriorityTicket<'a>(&'a KambiGate);

impl Drop for PriorityTicket<'_> {
    fn drop(&mut self) {
        let mut g = self.0.lock();
        g.priority_waiting = g.priority_waiting.saturating_sub(1);
    }
}

impl KambiGate {
    pub fn new(floor_ms: f64) -> Self {
        Self {
            inner: Mutex::new(GateState {
                next_at: Instant::now(),
                secondary_turn_at: Instant::now(),
                cooldown_until: None,
                interval_ms: START_INTERVAL_MS.max(floor_ms),
                floor_ms,
                consecutive_blocks: 0,
                refused_in_a_row: 0,
                refusal_pauses: 0,
                ok_streak: 0,
                priority_waiting: 0,
                requests: 0,
                blocks: 0,
                last_block: String::new(),
            }),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, GateState> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn try_slot(&self, lane: Lane, now: Instant) -> Slot {
        let mut g = self.lock();
        if let Some(until) = g.cooldown_until {
            if now < until {
                return Slot::Cooldown(until - now);
            }
            g.cooldown_until = None;
        }
        if now < g.next_at {
            return Slot::Wait(g.next_at - now);
        }
        if lane == Lane::Secondary && g.priority_waiting > 0 && now < g.secondary_turn_at {
            return Slot::Wait(Duration::from_millis(25));
        }
        let interval = Duration::from_micros((g.interval_ms * 1000.0) as u64);
        g.next_at = now + interval;
        if lane == Lane::Secondary {
            g.secondary_turn_at = now + interval * SECONDARY_EVERY;
        }
        g.requests += 1;
        Slot::Go
    }

    /// Waits for this lane's turn. During a cooldown it fails at once, so no request is sent.
    pub async fn acquire(&self, lane: Lane) -> Result<(), String> {
        let _ticket = if lane == Lane::Priority {
            self.lock().priority_waiting += 1;
            Some(PriorityTicket(self))
        } else {
            None
        };
        loop {
            match self.try_slot(lane, Instant::now()) {
                Slot::Go => return Ok(()),
                Slot::Cooldown(left) => return Err(format!("kambi cooldown, {} s left", left.as_secs() + 1)),
                Slot::Wait(d) => tokio::time::sleep(d).await,
            }
        }
    }

    /// Sleeps until no cooldown is active (called between cycles so a block is not counted as cycle errors).
    pub async fn wait_ready(&self) {
        loop {
            let left = {
                let g = self.lock();
                g.cooldown_until.and_then(|u| u.checked_duration_since(Instant::now()))
            };
            match left {
                Some(d) if !d.is_zero() => tokio::time::sleep(d).await,
                _ => return,
            }
        }
    }

    pub fn on_ok(&self) {
        let mut g = self.lock();
        g.consecutive_blocks = 0;
        g.refused_in_a_row = 0;
        g.refusal_pauses = 0;
        g.ok_streak += 1;
        if g.ok_streak >= 100 {
            g.ok_streak = 0;
            g.interval_ms = (g.interval_ms * 0.9).max(g.floor_ms);
        }
    }

    /// HTTP 401/403/410 without usable content. One skin or page can be closed on its own, so nothing happens until
    /// `REFUSED_LIMIT` in a row with no success in between; then Kambi is refusing us, and everything stops for
    /// 5 min, doubling to 60 min. It is not worked around: one request per pause shows when it is over.
    /// `reply` is the start of Kambi's answer, kept for `/health`.
    pub fn on_refused(&self, status: u16, reply: &str) {
        self.refused_at(status, reply, Instant::now());
    }

    fn refused_at(&self, status: u16, reply: &str, now: Instant) {
        let mut g = self.lock();
        g.refused_in_a_row += 1;
        if g.refused_in_a_row < REFUSED_LIMIT || g.cooldown_until.map_or(false, |u| now < u) {
            return;
        }
        let secs = (300u64 << g.refusal_pauses.min(4)).min(MAX_REFUSED_S);
        g.refusal_pauses += 1;
        g.cooldown_until = Some(now + Duration::from_secs(secs));
        g.last_block = format!(
            "{} HTTP {status} on {} requests in a row, paused {secs} s; reply: {reply}",
            chrono::Utc::now().format("%Y-%m-%dT%H:%M:%SZ"),
            g.refused_in_a_row
        );
    }

    /// HTTP 429/503. Requests already in flight when the first block lands count as the same block.
    pub fn on_block(&self, status: u16, retry_after_s: Option<u64>) {
        self.block_at(status, retry_after_s, Instant::now());
    }

    fn block_at(&self, status: u16, retry_after_s: Option<u64>, now: Instant) {
        let mut g = self.lock();
        g.blocks += 1;
        g.ok_streak = 0;
        if g.cooldown_until.map_or(false, |u| now < u) {
            return;
        }
        let backoff = 30u64 << g.consecutive_blocks.min(4);
        let secs = retry_after_s.unwrap_or(0).max(backoff).min(MAX_COOLDOWN_S);
        g.consecutive_blocks += 1;
        g.cooldown_until = Some(now + Duration::from_secs(secs));
        g.interval_ms = (g.interval_ms * 1.6).min(MAX_INTERVAL_MS);
        g.last_block = format!(
            "{} HTTP {status}, retry-after {:?}, paused {secs} s",
            chrono::Utc::now().format("%Y-%m-%dT%H:%M:%SZ"),
            retry_after_s
        );
    }

    /// Why Kambi skins are not being fetched right now: "refused" until the next success, "paused" for a rate limit.
    pub fn blocked_state(&self) -> Option<&'static str> {
        let g = self.lock();
        if g.refusal_pauses > 0 {
            Some("refused")
        } else if g.cooldown_until.map_or(false, |u| Instant::now() < u) {
            Some("paused")
        } else {
            None
        }
    }

    pub fn status_json(&self) -> serde_json::Value {
        let g = self.lock();
        let left = g
            .cooldown_until
            .and_then(|u| u.checked_duration_since(Instant::now()))
            .map_or(0, |d| d.as_secs());
        serde_json::json!({
            "interval_ms": g.interval_ms.round(),
            "floor_ms": g.floor_ms,
            "requests": g.requests,
            "blocks": g.blocks,
            "refused_in_a_row": g.refused_in_a_row,
            "cooldown_left_s": left,
            "last_block": g.last_block,
        })
    }
}

/// Floor between two requests: `KAMBI_MIN_INTERVAL_MS`, default 150 (400/min; the fleet used to send ~650/min).
pub fn kambi_gate() -> &'static KambiGate {
    static GATE: OnceLock<KambiGate> = OnceLock::new();
    GATE.get_or_init(|| {
        let floor = std::env::var("KAMBI_MIN_INTERVAL_MS")
            .ok()
            .and_then(|s| s.trim().parse::<f64>().ok())
            .filter(|v| *v >= 20.0)
            .unwrap_or(150.0);
        KambiGate::new(floor)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn spaces_requests_and_lets_priority_go_first() {
        let g = KambiGate::new(150.0);
        let t0 = Instant::now() + Duration::from_secs(1);
        assert_eq!(g.try_slot(Lane::Secondary, t0), Slot::Go);
        // Next slot only after the current interval (350 ms at start).
        assert_eq!(g.try_slot(Lane::Priority, t0), Slot::Wait(Duration::from_millis(350)));
        let t1 = t0 + Duration::from_millis(350);
        g.lock().priority_waiting = 1;
        assert_eq!(g.try_slot(Lane::Secondary, t1), Slot::Wait(Duration::from_millis(25)));
        assert_eq!(g.try_slot(Lane::Priority, t1), Slot::Go);
    }

    #[test]
    fn endless_priority_demand_leaves_the_secondary_lane_one_slot_in_four() {
        let g = KambiGate::new(150.0);
        g.lock().priority_waiting = 9; // the priority skins never run out of requests
        let t0 = Instant::now() + Duration::from_secs(1);
        let (mut pri, mut sec) = (0, 0);
        for i in 0..400u32 {
            let now = t0 + Duration::from_millis(350) * i;
            if g.try_slot(Lane::Secondary, now) == Slot::Go {
                sec += 1;
            } else if g.try_slot(Lane::Priority, now) == Slot::Go {
                pri += 1;
            }
        }
        assert_eq!((pri, sec), (300, 100));
    }

    #[test]
    fn a_block_pauses_every_lane_and_backs_off_once_per_burst() {
        let g = KambiGate::new(150.0);
        let t0 = Instant::now() + Duration::from_secs(1);
        g.block_at(429, None, t0);
        g.block_at(429, None, t0); // in flight during the same burst
        assert_eq!(g.try_slot(Lane::Priority, t0), Slot::Cooldown(Duration::from_secs(30)));
        assert_eq!(g.lock().consecutive_blocks, 1);
        assert_eq!(g.lock().interval_ms.round(), 560.0);
        let t1 = t0 + Duration::from_secs(30);
        assert_eq!(g.try_slot(Lane::Secondary, t1), Slot::Go);
        g.block_at(429, None, t1);
        assert_eq!(g.try_slot(Lane::Priority, t1), Slot::Cooldown(Duration::from_secs(60)));
        // Retry-After longer than our own backoff wins, capped at 600 s.
        let t2 = t1 + Duration::from_secs(60);
        g.block_at(429, Some(5_000), t2);
        assert_eq!(g.try_slot(Lane::Priority, t2), Slot::Cooldown(Duration::from_secs(600)));
        assert_eq!(g.lock().blocks, 4);
    }

    #[test]
    fn steady_refusals_pause_everything_but_single_closed_skins_do_not() {
        let g = KambiGate::new(150.0);
        let t0 = Instant::now() + Duration::from_secs(1);
        for _ in 0..500 {
            g.refused_at(410, "", t0);
            g.on_ok(); // another skin works
        }
        assert_eq!(g.try_slot(Lane::Secondary, t0), Slot::Go);
        for _ in 0..REFUSED_LIMIT + 3 {
            g.refused_at(410, "", t0); // the last three were already in flight
        }
        assert_eq!(g.try_slot(Lane::Priority, t0), Slot::Cooldown(Duration::from_secs(300)));
        // One more refusal after the pause doubles it; one success ends it.
        let t1 = t0 + Duration::from_secs(300);
        assert_ne!(g.try_slot(Lane::Priority, t1), Slot::Cooldown(Duration::from_secs(300)));
        g.refused_at(410, "", t1);
        assert_eq!(g.try_slot(Lane::Priority, t1), Slot::Cooldown(Duration::from_secs(600)));
        assert_eq!(g.blocked_state(), Some("refused"));
        g.on_ok();
        assert_eq!(g.lock().refused_in_a_row, 0);
        assert_ne!(g.blocked_state(), Some("refused"));
    }

    #[test]
    fn success_narrows_the_interval_down_to_the_floor() {
        let g = KambiGate::new(150.0);
        for _ in 0..2_000 {
            g.on_ok();
        }
        assert_eq!(g.lock().interval_ms, 150.0);
    }
}
