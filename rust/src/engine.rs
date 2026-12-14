use crate::bucket::TokenBucket;
use crate::bus::EventBus;
use crate::options::Options;
use crate::planner::{self, Chunk};
use crate::probe::{self, ProbeResult};
use crate::resume::{Meta, ResumeState};
use crate::scheduler::{AdaptiveGate, Controller};
use crate::util::{epoch_f64, safe_filename};
use crate::verify;
use crate::writer::PreallocatedFile;
use anyhow::{Result, anyhow, bail};
use futures_util::StreamExt;
use serde_json::{Value, json};
use std::collections::VecDeque;
use std::io::SeekFrom;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock};
use std::time::{Duration, Instant};
use tokio::fs::File;
use tokio::io::{AsyncSeekExt, AsyncWriteExt};
use tokio_util::sync::CancellationToken;

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum RunEnd {
    Completed,
    Paused,
    Failed,
}

#[derive(Clone)]
struct Task {
    chunk: Chunk,
    attempt: u32,
}

enum FetchErr {
    Stop,
    RateLimited,
    Other(String),
}

struct SpeedWindow {
    samples: VecDeque<(Instant, u64)>,
    speed: f64,
    last_sample: Instant,
    peak: f64,
}

pub struct RunState {
    pub chunks: Vec<Chunk>,
    pub done: Mutex<Vec<bool>>,
    pub bytes_now: AtomicU64,
    pub total: AtomicU64,
    pub base_bytes: u64,
    pub chunk_size: u64,
    pub errors: AtomicU64,
    pub rate_limited: AtomicU64,
    pub failed: Mutex<Vec<usize>>,
    queue: Mutex<VecDeque<Task>>,
    pub gate: Arc<AdaptiveGate>,
    pub controller: OnceLock<Arc<Controller>>,
    speed: Mutex<SpeedWindow>,
    pub stop: CancellationToken,
    pub part_path: PathBuf,
    pub resume: Mutex<Option<ResumeState>>,
    last_save: Mutex<Instant>,
    pub t_start: Instant,
    pub probe: ProbeResult,
    pub bus: Arc<EventBus>,
    pub worker_error: Mutex<Option<String>>,
}

impl RunState {
    fn all_done(&self) -> bool {
        lock(&self.queue).is_empty() && self.gate.active() == 0
    }

    fn remaining(&self) -> u64 {
        lock(&self.queue).len() as u64 + self.gate.active() as u64
    }

    fn speed_now(&self) -> f64 {
        let mut s = lock(&self.speed);
        let now = Instant::now();
        if now.duration_since(s.last_sample) < Duration::from_millis(50) {
            return s.speed;
        }
        s.last_sample = now;
        let bytes = self.bytes_now.load(Ordering::Relaxed);
        s.samples.push_back((now, bytes));
        while s.samples.len() > 2 && now.duration_since(s.samples[0].0) > Duration::from_secs(3) {
            s.samples.pop_front();
        }
        if s.samples.len() >= 2 {
            let (t0, b0) = s.samples[0];
            let (t1, b1) = *s.samples.back().unwrap();
            let dt = t1.duration_since(t0).as_secs_f64();
            if dt > 0.0 {
                s.speed = ((b1.saturating_sub(b0)) as f64 / dt).max(0.0);
                s.peak = s.peak.max(s.speed);
            }
        }
        s.speed
    }

    fn peak(&self) -> f64 {
        lock(&self.speed).peak
    }

    fn mark_done(&self, index: usize) {
        let mut d = lock(&self.done);
        if let Some(flag) = d.get_mut(index) {
            *flag = true;
        }
    }

    fn emit_progress(&self, active: usize) {
        let sp = self.speed_now();
        let elapsed = self.t_start.elapsed().as_secs_f64();
        let total = self.total.load(Ordering::Relaxed);
        // 用实际已写入字节而不是「已完成块字节」：小文件只有 1 块时，
        // 按块显示会一直停在 0%，直到整块下完才跳到 100%。
        let confirmed = self.bytes_now.load(Ordering::Relaxed);
        let session = confirmed.saturating_sub(self.base_bytes);
        let avg = if elapsed > 0.0 {
            session as f64 / elapsed
        } else {
            0.0
        };
        let percent = if total > 0 {
            (confirmed as f64 / total as f64 * 100.0).min(100.0)
        } else {
            0.0
        };
        let remain = total.saturating_sub(confirmed);
        let eta = if sp > 1.0 {
            Some(remain as f64 / sp)
        } else {
            None
        };
        let peak = self.peak().max(sp).max(avg);
        self.bus.emit(json!({
            "type": "progress",
            "downloaded": self.bytes_now.load(Ordering::Relaxed),
            "confirmed": confirmed,
            "total": total,
            "percent": (percent * 100.0).round() / 100.0,
            "speed": (sp * 10.0).round() / 10.0,
            "avg_speed": (avg * 10.0).round() / 10.0,
            "peak_speed": (peak * 10.0).round() / 10.0,
            "eta": eta,
            "active": active,
            "concurrency": self.gate.limit(),
            "errors": self.errors.load(Ordering::Relaxed),
            "elapsed": (elapsed * 100.0).round() / 100.0,
        }));
    }

    fn save_state(&self, force: bool) {
        let mut guard = lock(&self.resume);
        let Some(rs) = guard.as_mut() else { return };
        let now = Instant::now();
        {
            let mut last = lock(&self.last_save);
            if !force && now.duration_since(*last) < Duration::from_secs(2) {
                return;
            }
            *last = now;
        }
        let meta = Meta {
            size: self.total.load(Ordering::Relaxed),
            chunk_size: self.chunk_size,
            total_chunks: self.chunks.len(),
            etag: self.probe.etag.clone(),
            last_modified: self.probe.last_modified.clone(),
            final_url: Some(self.probe.final_url.clone()),
            saved_at: epoch_f64(),
        };
        let done = lock(&self.done).clone();
        let _ = rs.save(&meta, &done);
    }
}

pub struct Downloader {
    pub url: String,
    out_path: Mutex<String>,
    headers: Vec<(String, String)>,
    pub opt: Options,
    pub bus: Arc<EventBus>,
    stop: CancellationToken,
    run_state: Mutex<Option<Arc<RunState>>>,
    max_conc: AtomicUsize,
    bucket: Arc<Mutex<Option<Arc<TokenBucket>>>>,
}

impl Downloader {
    pub fn new(
        url: String,
        out_path: String,
        headers: Vec<(String, String)>,
        opt: Options,
        bus: Arc<EventBus>,
    ) -> Arc<Self> {
        let max_conc = opt.max_concurrency.clamp(1, 64);
        let bucket = opt
            .speed_limit
            .filter(|r| *r > 0)
            .map(|r| Arc::new(TokenBucket::new(r as f64)));
        Arc::new(Self {
            url,
            out_path: Mutex::new(out_path),
            headers,
            opt,
            bus,
            stop: CancellationToken::new(),
            run_state: Mutex::new(None),
            max_conc: AtomicUsize::new(max_conc),
            bucket: Arc::new(Mutex::new(bucket)),
        })
    }

    pub fn stop(&self) {
        self.stop.cancel();
    }

    pub fn out_path(&self) -> String {
        lock(&self.out_path).clone()
    }

    fn set_out_path(&self, p: String) {
        *lock(&self.out_path) = p;
    }

    fn part_path(&self) -> PathBuf {
        PathBuf::from(format!("{}.part", self.out_path()))
    }

    fn bucket(&self) -> Option<Arc<TokenBucket>> {
        lock(&self.bucket).clone()
    }

    pub async fn set_speed_limit(&self, rate: Option<u64>) {
        match rate.filter(|r| *r > 0) {
            Some(rate) => {
                let existing = self.bucket();
                match existing {
                    Some(b) => b.set_rate(rate as f64).await,
                    None => *lock(&self.bucket) = Some(Arc::new(TokenBucket::new(rate as f64))),
                }
            }
            None => *lock(&self.bucket) = None,
        }
    }

    pub async fn set_concurrency(&self, n: usize) {
        let n = n.clamp(1, 64);
        self.max_conc.store(n, Ordering::Relaxed);
        let rs = lock(&self.run_state).clone();
        if let Some(rs) = rs {
            if let Some(c) = rs.controller.get() {
                c.set_max(n);
                if !c.is_ramp() {
                    rs.gate.set_limit(n).await;
                }
            }
        }
    }

    fn save_state(&self, force: bool) {
        let rs = lock(&self.run_state).clone();
        if let Some(rs) = rs {
            rs.save_state(force);
        }
    }

    /// 引擎统一入口：内部错误只发一次 error 事件，不再向调用方重复抛。
    pub async fn run(&self) {
        if let Err(e) = self.run_inner().await {
            self.save_state(true);
            self.bus
                .emit(json!({"type": "error", "message": format!("{e:#}")}));
        }
    }

    async fn run_inner(&self) -> Result<()> {
        let t_start = Instant::now();
        let client = reqwest::Client::builder()
            .danger_accept_invalid_certs(self.opt.insecure)
            .cookie_store(true)
            .connect_timeout(Duration::from_secs(15))
            .read_timeout(Duration::from_secs(60))
            .build()?;

        self.bus.emit(json!({"type": "state", "state": "probing"}));
        let pr = probe::probe(&client, &self.url, &self.headers).await;
        self.bus.emit(pr.to_json());

        if pr.ssl_error {
            self.bus.emit(json!({
                "type": "error",
                "message": if pr.note.is_empty() { "HTTPS 证书校验失败" } else { pr.note.as_str() },
            }));
            return Ok(());
        }
        if pr.status >= 400 && pr.size.is_none() {
            self.bus.emit(json!({
                "type": "error",
                "message": if pr.note.is_empty() { format!("HTTP {}，无法下载", pr.status) } else { pr.note.clone() },
            }));
            return Ok(());
        }
        if pr.needs_auth {
            self.bus.emit(json!({
                "type": "error",
                "message": if pr.note.is_empty() { "链接需要登录或无权访问" } else { pr.note.as_str() },
            }));
            return Ok(());
        }
        if pr.size.is_none()
            && pr
                .content_type
                .as_deref()
                .unwrap_or("")
                .to_lowercase()
                .starts_with("text/html")
        {
            self.bus.emit(json!({
                "type": "error",
                "message": if pr.note.is_empty() { "返回的是网页而不是文件" } else { pr.note.as_str() },
            }));
            return Ok(());
        }

        if self.stop.is_cancelled() {
            self.bus.emit(json!({"type": "state", "state": "paused"}));
            return Ok(());
        }

        if self.opt.auto_name {
            if let Some(name) = safe_filename(pr.filename.as_deref()) {
                let dir = Path::new(&self.out_path())
                    .parent()
                    .map(Path::to_path_buf)
                    .unwrap_or_else(|| PathBuf::from("."));
                let p = dir.join(name);
                self.set_out_path(p.to_string_lossy().to_string());
            }
        }

        self.bus.emit(json!({"type": "state", "state": "running"}));

        let end = if pr.can_parallel() {
            self.run_parallel(&client, &pr, t_start).await?
        } else {
            self.run_single(&client, &pr, t_start).await?
        };

        match end {
            RunEnd::Completed => {}
            RunEnd::Paused => {
                self.save_state(true);
                self.bus.emit(json!({"type": "state", "state": "paused"}));
            }
            RunEnd::Failed => {
                self.save_state(true);
            }
        }
        Ok(())
    }

    // ---------------- 单流模式 ----------------

    async fn run_single(
        &self,
        client: &reqwest::Client,
        pr: &ProbeResult,
        t_start: Instant,
    ) -> Result<RunEnd> {
        let part = self.part_path();
        let initial_total = pr.size.unwrap_or(0);
        let gate = AdaptiveGate::new(1);
        let rs = Arc::new(RunState {
            chunks: Vec::new(),
            done: Mutex::new(Vec::new()),
            bytes_now: AtomicU64::new(0),
            total: AtomicU64::new(initial_total),
            base_bytes: 0,
            chunk_size: 0,
            errors: AtomicU64::new(0),
            rate_limited: AtomicU64::new(0),
            failed: Mutex::new(Vec::new()),
            queue: Mutex::new(VecDeque::new()),
            gate,
            controller: OnceLock::new(),
            speed: Mutex::new(SpeedWindow {
                samples: VecDeque::new(),
                speed: 0.0,
                last_sample: Instant::now(),
                peak: 0.0,
            }),
            stop: self.stop.clone(),
            part_path: part.clone(),
            resume: Mutex::new(None),
            last_save: Mutex::new(Instant::now() - Duration::from_secs(10)),
            t_start,
            probe: pr.clone(),
            bus: self.bus.clone(),
            worker_error: Mutex::new(None),
        });
        *lock(&self.run_state) = Some(rs.clone());

        self.bus.emit(json!({
            "type": "plan", "mode": "single", "size": initial_total,
            "chunk_size": 0, "total_chunks": 0, "resumed": false, "done_chunks": 0,
            "path": self.out_path(),
        }));

        let mut file = File::create(&part).await?;
        let headers = probe::build_headers(&self.headers);
        let resp = client.get(&self.url).headers(headers).send().await?;
        let status = resp.status().as_u16();
        if status >= 400 {
            bail!("HTTP {status}");
        }
        let total = if initial_total > 0 {
            initial_total
        } else {
            resp.headers()
                .get(reqwest::header::CONTENT_LENGTH)
                .and_then(|v| v.to_str().ok())
                .and_then(|v| v.trim().parse::<u64>().ok())
                .unwrap_or(0)
        };
        rs.total.store(total, Ordering::Relaxed);

        let mut got = 0u64;
        let mut last_emit = Instant::now();
        let mut stream = resp.bytes_stream();
        while let Some(item) = stream.next().await {
            if self.stop.is_cancelled() {
                drop(file);
                return Ok(RunEnd::Paused);
            }
            let data = item.map_err(|e| anyhow!("读取失败: {e}"))?;
            file.write_all(&data).await?;
            got += data.len() as u64;
            rs.bytes_now.store(got, Ordering::Relaxed);
            if let Some(b) = self.bucket() {
                b.consume(data.len() as u64).await;
            }
            if last_emit.elapsed() >= Duration::from_millis(200) {
                last_emit = Instant::now();
                rs.emit_progress(1);
            }
        }
        file.flush().await?;
        drop(file);

        if self.stop.is_cancelled() {
            return Ok(RunEnd::Paused);
        }
        if total > 0 && got != total {
            bail!("单流下载不完整: {got}/{total}");
        }
        let total = if total == 0 { got } else { total };
        rs.total.store(total, Ordering::Relaxed);
        rs.emit_progress(1);
        let done = self.finalize(&part, total, &rs).await?;
        Ok(if done {
            RunEnd::Completed
        } else {
            RunEnd::Failed
        })
    }

    // ---------------- 多连接分块模式 ----------------

    async fn run_parallel(
        &self,
        client: &reqwest::Client,
        pr: &ProbeResult,
        t_start: Instant,
    ) -> Result<RunEnd> {
        let size = pr.size.unwrap_or(0);
        if size == 0 {
            bail!("无法获取文件大小");
        }
        let cs = match self.opt.chunk_size.filter(|c| *c > 0) {
            Some(c) => c,
            None => planner::choose_chunk_size(
                size,
                self.max_conc.load(Ordering::Relaxed),
                planner::DEFAULT_CHUNK,
            ),
        };
        let chunks = planner::plan(size, cs);
        let total_chunks = chunks.len();
        let part = self.part_path();

        let mut done = vec![false; total_chunks];
        let mut resumed = false;
        let mut resume_state = ResumeState::load(&part);
        if let Some(rs) = resume_state.as_ref() {
            if rs.compatible(
                size,
                cs,
                total_chunks,
                pr.etag.as_deref(),
                pr.last_modified.as_deref(),
            ) {
                done = rs.done_list();
                resumed = true;
            } else {
                rs.remove();
                resume_state = None;
            }
        }
        let resume_state = resume_state.or_else(|| {
            Some(ResumeState {
                part_path: part.clone(),
                meta: Meta::default(),
                done_bits: String::new(),
            })
        });

        PreallocatedFile::new(&part, size).prepare()?;

        let done_bytes: u64 = chunks
            .iter()
            .enumerate()
            .filter(|(i, _)| done.get(*i).copied().unwrap_or(false))
            .map(|(_, c)| c.len())
            .sum();

        let mut queue = VecDeque::new();
        for (i, c) in chunks.iter().enumerate() {
            if !done.get(i).copied().unwrap_or(false) {
                queue.push_back(Task {
                    chunk: *c,
                    attempt: 0,
                });
            }
        }
        let pending = queue.len();
        let done_chunks = total_chunks - pending;

        self.bus.emit(json!({
            "type": "plan", "mode": "parallel", "size": size,
            "chunk_size": cs, "total_chunks": total_chunks,
            "resumed": resumed, "done_chunks": done_chunks,
            "path": self.out_path(),
        }));
        if resumed && pending > 0 {
            for (i, d) in done.iter().enumerate() {
                if *d {
                    self.bus.emit(json!({"type": "chunk", "i": i, "s": "done"}));
                }
            }
        }

        let gate = AdaptiveGate::new(1);
        let rs = Arc::new(RunState {
            chunks,
            done: Mutex::new(done),
            bytes_now: AtomicU64::new(done_bytes),
            total: AtomicU64::new(size),
            base_bytes: done_bytes,
            chunk_size: cs,
            errors: AtomicU64::new(0),
            rate_limited: AtomicU64::new(0),
            failed: Mutex::new(Vec::new()),
            queue: Mutex::new(queue),
            gate: gate.clone(),
            controller: OnceLock::new(),
            speed: Mutex::new(SpeedWindow {
                samples: VecDeque::new(),
                speed: 0.0,
                last_sample: Instant::now(),
                peak: 0.0,
            }),
            stop: self.stop.clone(),
            part_path: part.clone(),
            resume: Mutex::new(resume_state),
            last_save: Mutex::new(Instant::now() - Duration::from_secs(10)),
            t_start,
            probe: pr.clone(),
            bus: self.bus.clone(),
            worker_error: Mutex::new(None),
        });
        *lock(&self.run_state) = Some(rs.clone());

        if pending == 0 {
            let done = self.finalize(&part, size, &rs).await?;
            return Ok(if done {
                RunEnd::Completed
            } else {
                RunEnd::Failed
            });
        }

        let workers_n = self.max_conc.load(Ordering::Relaxed).min(pending).max(1);

        let weak = Arc::downgrade(&rs);
        let speed = {
            let w = weak.clone();
            Arc::new(move || w.upgrade().map(|r| r.speed_now()).unwrap_or(0.0))
                as Arc<dyn Fn() -> f64 + Send + Sync>
        };
        let errors = {
            let w = weak.clone();
            Arc::new(move || {
                w.upgrade()
                    .map(|r| r.errors.load(Ordering::Relaxed))
                    .unwrap_or(0)
            }) as Arc<dyn Fn() -> u64 + Send + Sync>
        };
        let remaining = {
            let w = weak;
            Arc::new(move || w.upgrade().map(|r| r.remaining()).unwrap_or(0))
                as Arc<dyn Fn() -> u64 + Send + Sync>
        };
        let controller = Controller::new(
            gate.clone(),
            self.bus.clone(),
            speed,
            errors,
            remaining,
            workers_n,
            self.opt.ramp_window,
            self.opt.min_gain,
        );
        let _ = rs.controller.set(controller.clone());

        let mut handles = Vec::with_capacity(workers_n);
        let ctx = WorkerCtx {
            url: self.url.clone(),
            headers: self.headers.clone(),
            retries: self.opt.retries,
            bus: self.bus.clone(),
            stop: self.stop.clone(),
            bucket: self.bucket.clone(),
        };
        for wid in 0..workers_n {
            let ctx2 = ctx.clone();
            let rs2 = rs.clone();
            let client2 = client.clone();
            handles.push(tokio::spawn(async move {
                worker(ctx2, rs2, client2, wid).await;
            }));
        }

        let ctrl = {
            let c = controller.clone();
            let rs2 = rs.clone();
            tokio::spawn(async move {
                c.run(rs2.stop.clone(), || {
                    rs2.stop.is_cancelled() || rs2.all_done()
                })
                .await;
            })
        };
        let prog = {
            let rs2 = rs.clone();
            let interval = self.opt.progress_interval;
            tokio::spawn(async move {
                loop {
                    tokio::time::sleep(interval).await;
                    let active = rs2.gate.active();
                    rs2.emit_progress(active);
                    if rs2.all_done() {
                        break;
                    }
                }
            })
        };

        for h in handles {
            let _ = h.await;
        }
        ctrl.abort();
        prog.abort();
        let _ = ctrl.await;
        let _ = prog.await;

        rs.save_state(true);

        if let Some(err) = lock(&rs.worker_error).clone() {
            self.bus.emit(json!({"type": "error", "message": err}));
            return Ok(RunEnd::Failed);
        }
        if self.stop.is_cancelled() {
            return Ok(RunEnd::Paused);
        }
        let failed = lock(&rs.failed).clone();
        if !failed.is_empty() {
            self.bus.emit(json!({
                "type": "error",
                "message": format!("{} 个分块重试耗尽，未完成下载", failed.len()),
            }));
            return Ok(RunEnd::Failed);
        }

        rs.emit_progress(0);
        let done = self.finalize(&part, size, &rs).await?;
        Ok(if done {
            RunEnd::Completed
        } else {
            RunEnd::Failed
        })
    }

    async fn finalize(&self, part: &Path, total: u64, rs: &Arc<RunState>) -> Result<bool> {
        self.bus.emit(json!({"type": "verify", "stage": "size"}));
        let part_buf = part.to_path_buf();
        let expected = if total > 0 { Some(total) } else { None };
        let (ok, msg) =
            tokio::task::spawn_blocking(move || verify::verify_size(&part_buf, expected))
                .await
                .map_err(|e| anyhow!("校验线程失败: {e}"))?;
        if !ok {
            self.bus
                .emit(json!({"type": "error", "message": format!("校验失败：{msg}")}));
            return Ok(false);
        }

        if let Some(expected_hash) = self.opt.verify_hash.clone() {
            self.bus.emit(json!({"type": "verify", "stage": "hash"}));
            let path = part.to_path_buf();
            let algo = self.opt.verify_algo.clone();
            let bus = self.bus.clone();
            let (ok, msg) = tokio::task::spawn_blocking(move || {
                let mut last = Instant::now();
                let mut cb = |done: u64, total: u64| {
                    if last.elapsed() >= Duration::from_millis(500) {
                        last = Instant::now();
                        let percent = if total > 0 {
                            (done as f64 / total as f64 * 100.0 * 100.0).round() / 100.0
                        } else {
                            0.0
                        };
                        bus.emit(json!({
                            "type": "verify", "stage": "hash",
                            "done": done, "total": total, "percent": percent,
                        }));
                    }
                };
                verify::verify_hash(&path, &expected_hash, &algo, Some(&mut cb))
            })
            .await
            .map_err(|e| anyhow!("校验线程失败: {e}"))?;
            if !ok {
                self.bus
                    .emit(json!({"type": "error", "message": format!("校验失败：{msg}")}));
                return Ok(false);
            }
        }

        let out = PathBuf::from(self.out_path());
        tokio::fs::rename(part, &out).await?;
        {
            let guard = lock(&rs.resume);
            if let Some(resume) = guard.as_ref() {
                resume.remove();
            }
        }

        let elapsed = rs.t_start.elapsed().as_secs_f64();
        let size = rs.total.load(Ordering::Relaxed);
        let session = size.saturating_sub(rs.base_bytes);
        let avg = if elapsed > 0.0 {
            session as f64 / elapsed
        } else {
            0.0
        };
        let strategy: Value = rs
            .controller
            .get()
            .map(|c| Value::Array(c.history()))
            .unwrap_or_else(|| Value::Array(Vec::new()));
        let peak = rs.peak().max(avg);
        self.bus.emit(json!({
            "type": "done",
            "path": out.to_string_lossy(),
            "size": size,
            "elapsed": (elapsed * 100.0).round() / 100.0,
            "avg_speed": (avg * 10.0).round() / 10.0,
            "peak_speed": (peak * 10.0).round() / 10.0,
            "strategy": strategy,
        }));
        self.bus.emit(json!({"type": "state", "state": "done"}));
        Ok(true)
    }
}

#[derive(Clone)]
struct WorkerCtx {
    url: String,
    headers: Vec<(String, String)>,
    retries: u32,
    bus: Arc<EventBus>,
    stop: CancellationToken,
    bucket: Arc<Mutex<Option<Arc<TokenBucket>>>>,
}

impl WorkerCtx {
    fn bucket(&self) -> Option<Arc<TokenBucket>> {
        lock(&self.bucket).clone()
    }
}

async fn worker(ctx: WorkerCtx, rs: Arc<RunState>, client: reqwest::Client, wid: usize) {
    let mut file = match tokio::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&rs.part_path)
        .await
    {
        Ok(f) => f,
        Err(e) => {
            *lock(&rs.worker_error) = Some(format!("打开 .part 失败: {e}"));
            rs.stop.cancel();
            return;
        }
    };

    loop {
        if rs.stop.is_cancelled() {
            break;
        }
        let task = { lock(&rs.queue).pop_front() };
        let Some(task) = task else { break };
        rs.gate.acquire().await;
        let idx = task.chunk.index;
        ctx.bus
            .emit(json!({"type": "chunk", "i": idx, "s": "active", "w": wid}));

        let mut requeue_free = false;
        let mut retry_delay = 0.0f64;
        let outcome = fetch(&ctx, &client, &rs, &task.chunk, &mut file).await;
        rs.gate.release();

        match outcome {
            Ok(()) => {
                rs.mark_done(idx);
                ctx.bus
                    .emit(json!({"type": "chunk", "i": idx, "s": "done"}));
                rs.save_state(false);
                continue;
            }
            Err(FetchErr::Stop) => {
                requeue_free = true;
            }
            Err(FetchErr::RateLimited) => {
                let floor = rs.controller.get().map(|c| c.best()).unwrap_or(1);
                let new_limit = floor.max(rs.gate.limit().saturating_sub(1)).max(1);
                rs.gate.set_limit(new_limit).await;
                let rl = rs.rate_limited.fetch_add(1, Ordering::Relaxed) + 1;
                rs.errors.fetch_add(1, Ordering::Relaxed);
                if rl < 300 {
                    requeue_free = true;
                    retry_delay = (0.4 + 0.12 * rl as f64).min(4.0);
                } else {
                    lock(&rs.failed).push(idx);
                    ctx.bus
                        .emit(json!({"type": "chunk", "i": idx, "s": "failed"}));
                }
            }
            Err(FetchErr::Other(e)) => {
                rs.errors.fetch_add(1, Ordering::Relaxed);
                let _ = e;
            }
        }

        if requeue_free {
            if retry_delay > 0.0 {
                tokio::time::sleep(Duration::from_secs_f64(retry_delay)).await;
            }
            if !rs.stop.is_cancelled() {
                lock(&rs.queue).push_back(Task {
                    chunk: task.chunk,
                    attempt: task.attempt,
                });
            }
            continue;
        }

        if task.attempt + 1 < ctx.retries {
            let delay = (1u64 << task.attempt.min(3)).min(8);
            tokio::time::sleep(Duration::from_secs(delay)).await;
            if !rs.stop.is_cancelled() {
                lock(&rs.queue).push_back(Task {
                    chunk: task.chunk,
                    attempt: task.attempt + 1,
                });
            }
        } else {
            lock(&rs.failed).push(idx);
            ctx.bus
                .emit(json!({"type": "chunk", "i": idx, "s": "failed"}));
        }
    }
}

async fn fetch(
    ctx: &WorkerCtx,
    client: &reqwest::Client,
    rs: &Arc<RunState>,
    chunk: &Chunk,
    file: &mut File,
) -> Result<(), FetchErr> {
    let expected = chunk.len();
    let mut got = 0u64;
    let result: Result<(), FetchErr> = async {
        let mut headers = probe::build_headers(&ctx.headers);
        headers.insert(
            reqwest::header::RANGE,
            reqwest::header::HeaderValue::from_str(&format!("bytes={}-{}", chunk.start, chunk.end))
                .map_err(|e| FetchErr::Other(e.to_string()))?,
        );
        let resp = client
            .get(&ctx.url)
            .headers(headers)
            .send()
            .await
            .map_err(|e| FetchErr::Other(e.to_string()))?;
        let status = resp.status().as_u16();
        if status == 429 || status == 503 {
            return Err(FetchErr::RateLimited);
        }
        if status == 200 {
            return Err(FetchErr::Other(
                "服务器对 Range 请求返回 200，分块下载不可用".to_string(),
            ));
        }
        if status != 206 {
            return Err(FetchErr::Other(format!("HTTP {status}")));
        }
        if let Some(cr) = resp
            .headers()
            .get(reqwest::header::CONTENT_RANGE)
            .and_then(|v| v.to_str().ok())
        {
            if let Some((start, _, _)) = probe::parse_content_range(cr) {
                if start != chunk.start {
                    return Err(FetchErr::Other(format!("服务器返回的区间起点不对: {cr}")));
                }
            }
        }

        file.seek(SeekFrom::Start(chunk.start))
            .await
            .map_err(|e| FetchErr::Other(e.to_string()))?;
        let mut stream = resp.bytes_stream();
        while let Some(item) = stream.next().await {
            if ctx.stop.is_cancelled() {
                return Err(FetchErr::Stop);
            }
            let data = item.map_err(|e| FetchErr::Other(e.to_string()))?;
            file.write_all(&data)
                .await
                .map_err(|e| FetchErr::Other(e.to_string()))?;
            let n = data.len() as u64;
            got += n;
            rs.bytes_now.fetch_add(n, Ordering::Relaxed);
            if let Some(b) = ctx.bucket() {
                b.consume(n).await;
            }
        }
        if got != expected {
            return Err(FetchErr::Other(format!("分块长度不足 {got}/{expected}")));
        }
        Ok(())
    }
    .await;

    if result.is_err() {
        rs.bytes_now.fetch_sub(got, Ordering::Relaxed);
    }
    result
}
