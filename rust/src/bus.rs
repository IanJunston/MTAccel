use serde_json::{Value, json};
use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use tokio::sync::broadcast;

pub const VERSION: &str = "0.3.0";
const HISTORY_LIMIT: usize = 30_000;

#[derive(Clone)]
pub struct Record {
    pub seq: u64,
    pub ev: Arc<Value>,
}

pub struct EventBus {
    seq: AtomicU64,
    history: Mutex<VecDeque<Record>>,
    tx: broadcast::Sender<Record>,
    status: Mutex<String>,
    last_progress: Mutex<Value>,
    last_done: Mutex<Option<String>>,
    last_error: Mutex<String>,
    task: Mutex<Value>,
    probe: Mutex<Value>,
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

impl EventBus {
    pub fn new() -> Arc<Self> {
        let (tx, _) = broadcast::channel(4096);
        Arc::new(Self {
            seq: AtomicU64::new(0),
            history: Mutex::new(VecDeque::with_capacity(256)),
            tx,
            status: Mutex::new("idle".to_string()),
            last_progress: Mutex::new(Value::Object(Default::default())),
            last_done: Mutex::new(None),
            last_error: Mutex::new(String::new()),
            task: Mutex::new(Value::Object(Default::default())),
            probe: Mutex::new(Value::Object(Default::default())),
        })
    }

    pub fn subscribe(&self) -> broadcast::Receiver<Record> {
        self.tx.subscribe()
    }

    pub fn reset(&self) {
        lock(&self.history).clear();
        *lock(&self.status) = "running".to_string();
        *lock(&self.last_progress) = Value::Object(Default::default());
        *lock(&self.last_done) = None;
        *lock(&self.last_error) = String::new();
        *lock(&self.task) = Value::Object(Default::default());
        *lock(&self.probe) = Value::Object(Default::default());
    }

    pub fn emit(&self, ev: Value) {
        let typ = ev.get("type").and_then(Value::as_str).unwrap_or("");
        match typ {
            "probe" => *lock(&self.probe) = ev.clone(),
            "progress" => *lock(&self.last_progress) = ev.clone(),
            "state" => {
                if let Some(s) = ev.get("state").and_then(Value::as_str) {
                    *lock(&self.status) = s.to_string();
                }
            }
            "error" => {
                *lock(&self.status) = "error".to_string();
                let msg = ev
                    .get("message")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                *lock(&self.last_error) = msg.clone();
                let mut t = lock(&self.task);
                if t.is_object() {
                    t["error"] = Value::String(msg);
                }
            }
            "plan" => {
                let mut t = lock(&self.task);
                if t.is_object() {
                    for k in [
                        "mode",
                        "chunk_size",
                        "total_chunks",
                        "resumed",
                        "size",
                        "done_chunks",
                    ] {
                        if let Some(v) = ev.get(k) {
                            t[k] = v.clone();
                        }
                    }
                    if let Some(p) = ev.get("path") {
                        t["output"] = p.clone();
                    }
                }
            }
            "done" => {
                let path = ev.get("path").and_then(Value::as_str).map(str::to_string);
                *lock(&self.last_done) = path.clone();
                *lock(&self.status) = "done".to_string();
                let mut t = lock(&self.task);
                if t.is_object() {
                    for k in ["size", "elapsed", "avg_speed", "peak_speed"] {
                        if let Some(v) = ev.get(k) {
                            t[k] = v.clone();
                        }
                    }
                    if let Some(p) = path {
                        t["output"] = Value::String(p);
                    }
                }
            }
            _ => {}
        }

        let seq = self.seq.fetch_add(1, Ordering::Relaxed) + 1;
        let rec = Record {
            seq,
            ev: Arc::new(ev),
        };
        {
            let mut h = lock(&self.history);
            h.push_back(rec.clone());
            if h.len() > HISTORY_LIMIT {
                let drop_n = h.len() - HISTORY_LIMIT;
                h.drain(0..drop_n);
            }
        }
        let _ = self.tx.send(rec);
    }

    pub fn history_after(&self, last_id: u64) -> Vec<Record> {
        lock(&self.history)
            .iter()
            .filter(|r| r.seq > last_id)
            .cloned()
            .collect()
    }

    pub fn status(&self) -> String {
        lock(&self.status).clone()
    }

    pub fn last_progress(&self) -> Value {
        lock(&self.last_progress).clone()
    }

    pub fn progress_nonempty(&self) -> bool {
        lock(&self.last_progress)
            .get("total")
            .and_then(Value::as_u64)
            .unwrap_or(0)
            > 0
    }

    pub fn last_done(&self) -> Option<String> {
        lock(&self.last_done).clone()
    }

    pub fn last_error(&self) -> String {
        lock(&self.last_error).clone()
    }

    pub fn task(&self) -> Value {
        lock(&self.task).clone()
    }

    pub fn set_task(&self, t: Value) {
        *lock(&self.task) = t;
    }

    pub fn probe(&self) -> Value {
        lock(&self.probe).clone()
    }

    pub fn state_json(&self, download_dir: &str, busy: bool) -> Value {
        json!({
            "status": self.status(),
            "busy": busy,
            "download_dir": download_dir,
            "last_done": self.last_done(),
            "last_error": self.last_error(),
            "task": self.task(),
            "probe": self.probe(),
            "version": VERSION,
            "progress": self.last_progress(),
        })
    }
}
