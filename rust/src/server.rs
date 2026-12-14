use crate::bus::{EventBus, Record};
use crate::engine::Downloader;
use crate::options::{Options, parse_verify};
use crate::platform;
use crate::util::{clean_path, epoch_f64, guess_name, safe_filename};
use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde_json::{Value, json};
use std::convert::Infallible;
use std::path::{Component, Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;
use tokio::net::TcpListener;

const INDEX_HTML: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../app/web/index.html"
));

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

struct TaskSlot {
    dl: Arc<Downloader>,
    handle: tokio::task::JoinHandle<()>,
}

pub struct AppState {
    pub bus: Arc<EventBus>,
    pub download_dir: PathBuf,
    tasks: Mutex<Option<TaskSlot>>,
}

impl AppState {
    fn busy(&self) -> bool {
        lock(&self.tasks)
            .as_ref()
            .map(|t| !t.handle.is_finished())
            .unwrap_or(false)
    }
}

struct ApiError(StatusCode, String);

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (self.0, Json(json!({ "message": self.1 }))).into_response()
    }
}

fn bad_request(msg: impl Into<String>) -> ApiError {
    ApiError(StatusCode::BAD_REQUEST, msg.into())
}

fn conflict(msg: impl Into<String>) -> ApiError {
    ApiError(StatusCode::CONFLICT, msg.into())
}

fn body_json(body: &Bytes) -> Result<Value, ApiError> {
    if body.is_empty() {
        return Ok(json!({}));
    }
    let v: Value = serde_json::from_slice(body).map_err(|_| bad_request("请求体必须是 JSON"))?;
    if !v.is_object() {
        return Err(bad_request("请求体必须是 JSON 对象"));
    }
    Ok(v)
}

fn value_string(v: Option<&Value>) -> Option<String> {
    match v? {
        Value::String(s) => Some(s.clone()),
        Value::Number(n) => Some(n.to_string()),
        Value::Bool(b) => Some(b.to_string()),
        _ => None,
    }
}

fn headers_from(v: Option<&Value>) -> Vec<(String, String)> {
    match v {
        Some(Value::Object(map)) => map
            .iter()
            .filter_map(|(k, v)| value_string(Some(v)).map(|s| (k.clone(), s)))
            .collect(),
        Some(Value::Array(arr)) => arr
            .iter()
            .filter_map(|item| {
                let a = item.as_array()?;
                if a.len() != 2 {
                    return None;
                }
                Some((value_string(Some(&a[0]))?, value_string(Some(&a[1]))?))
            })
            .collect(),
        _ => Vec::new(),
    }
}

/// 相对路径限制在下载目录内；绝对路径保持用户指定。
fn safe_output_path(dir: &Path, out: &str) -> PathBuf {
    let p = Path::new(out);
    let target = if p.is_absolute() {
        p.to_path_buf()
    } else {
        let mut acc = dir.to_path_buf();
        let mut escaped = false;
        for c in p.components() {
            match c {
                Component::Normal(part) => acc.push(part),
                Component::CurDir => {}
                _ => {
                    escaped = true;
                    break;
                }
            }
        }
        if escaped {
            dir.join(p.file_name().unwrap_or_default())
        } else {
            acc
        }
    };
    if let Some(parent) = target.parent() {
        let _ = std::fs::create_dir_all(parent);
    }
    target
}

fn sanitize_output_name(out: &str) -> String {
    let p = Path::new(out);
    let parent = p.parent().filter(|x| !x.as_os_str().is_empty());
    let name = p
        .file_name()
        .and_then(|s| s.to_str())
        .and_then(|s| safe_filename(Some(s)))
        .unwrap_or_else(|| "download.bin".to_string());
    match parent {
        Some(parent) => parent.join(name).to_string_lossy().to_string(),
        None => name,
    }
}

async fn index() -> Response {
    let mut resp = Html(INDEX_HTML).into_response();
    resp.headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    resp
}

fn to_event(rec: &Record, replay: bool) -> Event {
    let mut v = (*rec.ev).clone();
    if replay {
        if let Some(obj) = v.as_object_mut() {
            obj.insert("_replay".to_string(), Value::Bool(true));
        }
    }
    let data = serde_json::to_string(&v).unwrap_or_else(|_| "{}".to_string());
    Event::default().id(rec.seq.to_string()).data(data)
}

async fn events(
    State(st): State<Arc<AppState>>,
    headers: HeaderMap,
) -> Sse<impl futures_util::Stream<Item = Result<Event, Infallible>>> {
    let last_id = headers
        .get("last-event-id")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.trim().parse::<u64>().ok())
        .unwrap_or(0);
    let mut rx = st.bus.subscribe();
    let history = st.bus.history_after(last_id);
    let mut last_seq = history.last().map(|r| r.seq).unwrap_or(last_id);
    let bus = st.bus.clone();

    let stream = async_stream::stream! {
        for rec in history {
            last_seq = last_seq.max(rec.seq);
            yield Ok::<Event, Infallible>(to_event(&rec, true));
        }
        loop {
            match rx.recv().await {
                Ok(rec) => {
                    if rec.seq > last_seq {
                        last_seq = rec.seq;
                        yield Ok(to_event(&rec, false));
                    }
                }
                Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {
                    for rec in bus.history_after(last_seq) {
                        last_seq = last_seq.max(rec.seq);
                        yield Ok(to_event(&rec, true));
                    }
                }
                Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
            }
        }
    };

    Sse::new(stream).keep_alive(
        KeepAlive::new()
            .interval(Duration::from_secs(15))
            .text("ping"),
    )
}

async fn start(State(st): State<Arc<AppState>>, body: Bytes) -> Result<Json<Value>, ApiError> {
    let data = body_json(&body)?;
    if st.busy() {
        return Err(conflict("已有下载任务在进行，请先停止"));
    }

    let url = value_string(data.get("url"))
        .unwrap_or_default()
        .trim()
        .to_string();
    if !(url.starts_with("http://") || url.starts_with("https://")) {
        return Err(bad_request("只支持 http/https 直链"));
    }

    let out_given = value_string(data.get("output"))
        .map(|s| !s.trim().is_empty())
        .unwrap_or(false);
    let out_raw = value_string(data.get("output"))
        .unwrap_or_default()
        .trim()
        .to_string();
    let out_name = if out_raw.is_empty() {
        safe_filename(Some(&guess_name(&url))).unwrap_or_else(|| "download.bin".to_string())
    } else {
        sanitize_output_name(&out_raw)
    };
    let out_path = safe_output_path(&st.download_dir, &out_name);
    let out = out_path.to_string_lossy().to_string();

    let headers = headers_from(data.get("headers"));
    let max_c = data
        .get("max_concurrency")
        .and_then(|v| v.as_u64())
        .unwrap_or(32)
        .clamp(1, 64) as usize;
    let speed_limit = data.get("speed_limit").and_then(|v| match v {
        Value::Number(n) => n.as_f64().filter(|x| *x > 0.0).map(|x| x as u64),
        _ => None,
    });
    let (verify_hash, verify_algo) = parse_verify(
        value_string(data.get("verify_hash"))
            .as_deref()
            .filter(|s| !s.trim().is_empty()),
        value_string(data.get("verify_algo")).as_deref(),
    );
    let insecure = data
        .get("insecure")
        .and_then(Value::as_bool)
        .unwrap_or(false);

    let opt = Options {
        max_concurrency: max_c,
        speed_limit,
        verify_hash: verify_hash.clone(),
        verify_algo: verify_algo.clone(),
        insecure,
        auto_name: !out_given,
        ..Options::default()
    };

    st.bus.reset();
    let verify_display = verify_hash.as_deref().map(|h| {
        if h.chars().count() > 10 {
            format!("{}…", h.chars().take(10).collect::<String>())
        } else {
            h.to_string()
        }
    });
    st.bus.set_task(json!({
        "url": url.clone(),
        "output": out.clone(),
        "max_concurrency": max_c,
        "speed_limit": speed_limit,
        "verify_algo": if verify_hash.is_some() { Some(verify_algo) } else { None },
        "verify_hash": verify_display,
        "started_at": epoch_f64(),
        "mode": Value::Null,
        "chunk_size": Value::Null,
        "total_chunks": Value::Null,
        "resumed": false,
        "done_chunks": 0,
        "size": Value::Null,
        "elapsed": Value::Null,
        "avg_speed": Value::Null,
        "peak_speed": Value::Null,
        "error": Value::Null,
    }));

    let dl = Downloader::new(url, out.clone(), headers, opt, st.bus.clone());
    let dl2 = dl.clone();
    let handle = tokio::spawn(async move {
        dl2.run().await;
    });
    *lock(&st.tasks) = Some(TaskSlot { dl, handle });

    Ok(Json(json!({
        "ok": true,
        "output": out,
        "max_concurrency": max_c,
    })))
}

async fn stop(State(st): State<Arc<AppState>>) -> Json<Value> {
    let (dl, status, has_progress, abort) = {
        let guard = lock(&st.tasks);
        let Some(slot) = guard.as_ref() else {
            return Json(json!({"ok": false, "message": "没有进行中的任务"}));
        };
        if slot.handle.is_finished() {
            return Json(json!({"ok": false, "message": "没有进行中的任务"}));
        }
        let status = st.bus.status();
        let has_progress = st.bus.progress_nonempty();
        let abort = status == "probing" || (status == "running" && !has_progress);
        (slot.dl.clone(), status, has_progress, abort)
    };
    dl.stop();
    if abort {
        {
            let guard = lock(&st.tasks);
            if let Some(slot) = guard.as_ref() {
                slot.handle.abort();
            }
        }
        st.bus.emit(json!({"type": "state", "state": "paused"}));
        return Json(json!({"ok": true, "message": "已取消探测"}));
    }
    let _ = (status, has_progress);
    Json(json!({"ok": true, "message": "已请求停止"}))
}

async fn config(State(st): State<Arc<AppState>>, body: Bytes) -> Result<Json<Value>, ApiError> {
    let data = body_json(&body)?;
    let dl = {
        let guard = lock(&st.tasks);
        match guard.as_ref() {
            Some(slot) if !slot.handle.is_finished() => Some(slot.dl.clone()),
            _ => None,
        }
    };
    let Some(dl) = dl else {
        return Ok(Json(json!({"ok": true, "applied": {}, "running": false})));
    };

    let mut applied = serde_json::Map::new();
    if let Some(v) = data.get("max_concurrency") {
        if let Some(n) = v.as_u64() {
            let n = n.clamp(1, 64) as usize;
            dl.set_concurrency(n).await;
            applied.insert("max_concurrency".to_string(), json!(n));
        }
    }
    if let Some(v) = data.get("speed_limit") {
        let rate = match v {
            Value::Number(n) => n.as_f64().filter(|x| *x > 0.0).map(|x| x as u64),
            _ => None,
        };
        dl.set_speed_limit(rate).await;
        applied.insert(
            "speed_limit".to_string(),
            rate.map(|r| json!(r)).unwrap_or(Value::Null),
        );
    }
    Ok(Json(
        json!({"ok": true, "applied": applied, "running": true}),
    ))
}

async fn state(State(st): State<Arc<AppState>>) -> Json<Value> {
    Json(
        st.bus
            .state_json(&st.download_dir.to_string_lossy(), st.busy()),
    )
}

async fn reveal(State(st): State<Arc<AppState>>, body: Bytes) -> Json<Value> {
    let data = body_json(&body).unwrap_or_else(|_| json!({}));
    let dd = clean_path(
        std::fs::canonicalize(&st.download_dir).unwrap_or_else(|_| st.download_dir.clone()),
    );
    let requested = value_string(data.get("path"));
    let target = if let Some(p) = requested {
        match std::fs::canonicalize(PathBuf::from(p)) {
            Ok(c) if clean_path(c.clone()).starts_with(&dd) => clean_path(c),
            _ => dd.clone(),
        }
    } else {
        st.bus
            .last_done()
            .map(PathBuf::from)
            .filter(|p| p.exists())
            .unwrap_or_else(|| dd.clone())
    };
    let folder = if target.is_file() {
        target.parent().map(Path::to_path_buf).unwrap_or(dd)
    } else {
        target
    };
    match platform::open_folder(&folder) {
        Ok(()) => Json(json!({"ok": true, "path": folder.to_string_lossy()})),
        Err(e) => Json(json!({"ok": false, "message": format!("无法打开目录: {e}")})),
    }
}

pub async fn run_server(port: u16, download_dir: PathBuf, no_browser: bool) -> anyhow::Result<()> {
    std::fs::create_dir_all(&download_dir)?;
    let download_dir = clean_path(std::fs::canonicalize(&download_dir).unwrap_or(download_dir));
    let bus = EventBus::new();
    let st = Arc::new(AppState {
        bus: bus.clone(),
        download_dir: download_dir.clone(),
        tasks: Mutex::new(None),
    });

    let app = Router::new()
        .route("/", get(index))
        .route("/api/events", get(events))
        .route("/api/start", post(start))
        .route("/api/stop", post(stop))
        .route("/api/config", post(config))
        .route("/api/state", get(state))
        .route("/api/reveal", post(reveal))
        .layer(DefaultBodyLimit::max(1024 * 1024))
        .with_state(st.clone());

    let mut bound = None;
    let mut p = port;
    for _ in 0..30 {
        match TcpListener::bind(("127.0.0.1", p)).await {
            Ok(l) => {
                bound = Some((l, p));
                break;
            }
            Err(_) => p = p.wrapping_add(1),
        }
    }
    let Some((listener, port)) = bound else {
        anyhow::bail!("找不到可用端口");
    };

    platform::set_console_title("MTAccel 多线程下载加速器");
    let url = format!("http://127.0.0.1:{port}/");
    println!("面板已启动: {url}");
    println!("下载目录: {}", download_dir.to_string_lossy());
    println!("按 Ctrl+C 退出");
    if !no_browser {
        let _ = platform::open_url(&url);
    }

    let serve = axum::serve(listener, app);
    tokio::select! {
        r = serve => { r?; }
        _ = tokio::signal::ctrl_c() => {}
    }

    if let Some(slot) = lock(&st.tasks).as_ref() {
        slot.dl.stop();
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
    Ok(())
}
