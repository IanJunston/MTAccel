use crate::bus::EventBus;
use crate::util::epoch_f64;
use serde_json::{Value, json};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;
use tokio::sync::Notify;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

struct GateState {
    limit: usize,
    active: usize,
}

/// 可动态调整上限的并发闸门。
pub struct AdaptiveGate {
    state: Mutex<GateState>,
    notify: Notify,
}

impl AdaptiveGate {
    pub fn new(limit: usize) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(GateState {
                limit: limit.max(1),
                active: 0,
            }),
            notify: Notify::new(),
        })
    }

    pub fn limit(&self) -> usize {
        lock(&self.state).limit
    }

    pub fn active(&self) -> usize {
        lock(&self.state).active
    }

    pub async fn acquire(&self) {
        loop {
            {
                let mut s = lock(&self.state);
                if s.active < s.limit {
                    s.active += 1;
                    return;
                }
            }
            // release / set_limit 会 notify；20ms 超时兜底，避免通知丢失后永久卡住
            let _ = tokio::time::timeout(Duration::from_millis(20), self.notify.notified()).await;
        }
    }

    pub fn release(&self) {
        let mut s = lock(&self.state);
        s.active = s.active.saturating_sub(1);
        drop(s);
        self.notify.notify_waiters();
    }

    pub async fn set_limit(&self, n: usize) {
        let n = n.max(1).min(64);
        let changed = {
            let mut s = lock(&self.state);
            let changed = s.limit != n;
            s.limit = n;
            changed
        };
        if changed {
            self.notify.notify_waiters();
        }
    }
}

const PHASE_INIT: u8 = 0;
const PHASE_RAMP: u8 = 1;
const PHASE_STEADY: u8 = 2;

/// 爬坡探测 + AIMD 稳态微调。
pub struct Controller {
    gate: Arc<AdaptiveGate>,
    bus: Arc<EventBus>,
    speed: Arc<dyn Fn() -> f64 + Send + Sync>,
    errors: Arc<dyn Fn() -> u64 + Send + Sync>,
    remaining: Arc<dyn Fn() -> u64 + Send + Sync>,
    max: AtomicUsize,
    best: AtomicUsize,
    phase: std::sync::atomic::AtomicU8,
    history: Mutex<Vec<Value>>,
    penalty_until: Mutex<Option<Instant>>,
    ramp_window: Duration,
    min_gain: f64,
    probe_up_interval: Duration,
    penalty_window: Duration,
}

impl Controller {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        gate: Arc<AdaptiveGate>,
        bus: Arc<EventBus>,
        speed: Arc<dyn Fn() -> f64 + Send + Sync>,
        errors: Arc<dyn Fn() -> u64 + Send + Sync>,
        remaining: Arc<dyn Fn() -> u64 + Send + Sync>,
        max_concurrency: usize,
        ramp_window: Duration,
        min_gain: f64,
    ) -> Arc<Self> {
        Arc::new(Self {
            gate,
            bus,
            speed,
            errors,
            remaining,
            max: AtomicUsize::new(max_concurrency.max(1)),
            best: AtomicUsize::new(1),
            phase: std::sync::atomic::AtomicU8::new(PHASE_INIT),
            history: Mutex::new(Vec::new()),
            penalty_until: Mutex::new(None),
            ramp_window,
            min_gain,
            probe_up_interval: Duration::from_secs(5),
            penalty_window: Duration::from_secs(30),
        })
    }

    pub fn set_max(&self, n: usize) {
        self.max.store(n.clamp(1, 64), Ordering::Relaxed);
    }

    pub fn max(&self) -> usize {
        self.max.load(Ordering::Relaxed)
    }

    pub fn best(&self) -> usize {
        self.best.load(Ordering::Relaxed).max(1)
    }

    pub fn is_ramp(&self) -> bool {
        self.phase.load(Ordering::Relaxed) == PHASE_RAMP
    }

    pub fn history(&self) -> Vec<Value> {
        lock(&self.history).clone()
    }

    fn set_phase(&self, p: u8) {
        self.phase.store(p, Ordering::Relaxed);
    }

    fn log(&self, phase: &str, concurrency: usize, speed: f64, gain: Option<f64>, reason: &str) {
        let entry = json!({
            "phase": phase,
            "concurrency": concurrency,
            "speed": (speed * 10.0).round() / 10.0,
            "gain": gain.map(|g| (g * 10000.0).round() / 10000.0),
            "reason": reason,
            "t": epoch_f64(),
        });
        {
            let mut h = lock(&self.history);
            h.push(entry.clone());
            if h.len() > 1000 {
                let drop_n = h.len() - 1000;
                h.drain(0..drop_n);
            }
        }
        let mut ev = entry;
        if let Some(obj) = ev.as_object_mut() {
            obj.insert("type".to_string(), Value::String("strategy".to_string()));
        }
        self.bus.emit(ev);
    }

    async fn snooze(&self, d: Duration, stop: &CancellationToken) -> bool {
        tokio::select! {
            _ = tokio::time::sleep(d) => true,
            _ = stop.cancelled() => false,
        }
    }

    pub async fn run<F>(&self, stop: CancellationToken, should_stop: F)
    where
        F: Fn() -> bool + Send + Sync,
    {
        self.ramp(&stop, &should_stop).await;
        if !should_stop() {
            self.steady(&stop, &should_stop).await;
        }
    }

    async fn ramp<F>(&self, stop: &CancellationToken, should_stop: &F)
    where
        F: Fn() -> bool + Send + Sync,
    {
        self.set_phase(PHASE_RAMP);
        let mut level: usize = 1;
        self.gate.set_limit(1).await;
        if !self.snooze(self.ramp_window, stop).await || should_stop() {
            return;
        }
        let mut prev = (self.speed)();
        let err_base = (self.errors)();
        self.log("ramp", 1, prev, None, "单连接基线");
        self.best.store(1, Ordering::Relaxed);

        while level < self.max() && !should_stop() {
            let nxt = (level * 2).min(self.max());
            self.gate.set_limit(nxt).await;
            if !self.snooze(self.ramp_window, stop).await || should_stop() {
                return;
            }
            let cur = (self.speed)();
            let err_now = (self.errors)();
            if err_now > err_base {
                self.gate.set_limit(level).await;
                self.best.store(level, Ordering::Relaxed);
                *lock(&self.penalty_until) = Some(Instant::now() + self.penalty_window);
                self.log(
                    "ramp",
                    nxt,
                    cur,
                    None,
                    &format!(
                        "该档触发 {} 次错误（限流/超时），回退锁定 {} 并发",
                        err_now - err_base,
                        level
                    ),
                );
                return;
            }
            let gain = if prev > 0.0 { (cur - prev) / prev } else { 1.0 };
            if prev > 0.0 && gain < self.min_gain {
                self.gate.set_limit(level).await;
                self.best.store(level, Ordering::Relaxed);
                self.log(
                    "ramp",
                    nxt,
                    cur,
                    Some(gain),
                    &format!(
                        "边际增益 {:.0}% < {:.0}%，回退并锁定 {} 并发",
                        gain * 100.0,
                        self.min_gain * 100.0,
                        level
                    ),
                );
                return;
            }
            self.log("ramp", nxt, cur, Some(gain), "增益达标，继续爬坡");
            level = nxt;
            prev = cur;
            self.best.store(level, Ordering::Relaxed);
        }
        self.log("ramp", level, prev, None, "已达并发上限");
    }

    async fn steady<F>(&self, stop: &CancellationToken, should_stop: &F)
    where
        F: Fn() -> bool + Send + Sync,
    {
        self.set_phase(PHASE_STEADY);
        let mut prev = (self.speed)();
        let mut last_err = (self.errors)();
        let mut stable_since = Instant::now();

        while !should_stop() {
            if !self.snooze(Duration::from_secs(1), stop).await {
                break;
            }
            if should_stop() {
                break;
            }
            let now = Instant::now();
            let cur = (self.speed)();
            let err = (self.errors)();
            let new_err = err > last_err;
            last_err = err;
            let limit = self.gate.limit();

            if new_err {
                *lock(&self.penalty_until) = Some(now + self.penalty_window);
                if limit > self.best() {
                    self.gate.set_limit(self.best()).await;
                    self.log(
                        "aimd",
                        self.best(),
                        cur,
                        None,
                        "遇到限流，直接退回已验证的安全并发",
                    );
                    stable_since = now;
                    prev = cur;
                    continue;
                }
            }

            let remaining = (self.remaining)();
            if remaining <= (limit as u64) * 2 {
                prev = cur;
                continue;
            }

            let penalized = lock(&self.penalty_until).map(|t| now < t).unwrap_or(false);

            if prev > 0.0 && cur < prev * 0.85 && self.gate.active() >= limit && limit > 1 {
                self.gate.set_limit(limit - 1).await;
                self.log("aimd", limit - 1, cur, None, "速度下滑且连接打满，降档");
                stable_since = now;
            } else if !new_err
                && !penalized
                && now.duration_since(stable_since) > self.probe_up_interval
                && limit < self.max()
            {
                self.gate.set_limit(limit + 1).await;
                self.log("aimd", limit + 1, cur, None, "稳定，试探升档");
                stable_since = now;
            }
            prev = cur;
        }
    }
}
