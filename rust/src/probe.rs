use crate::util::{is_login_url, parse_content_disposition};
use reqwest::Client;
use reqwest::header::{
    ACCEPT_ENCODING, ACCEPT_RANGES, CONTENT_DISPOSITION, CONTENT_LENGTH, CONTENT_TYPE, ETAG,
    HeaderMap, HeaderName, HeaderValue, LAST_MODIFIED, RANGE, USER_AGENT,
};
use serde_json::{Value, json};
use std::time::{Duration, Instant};

pub const DEFAULT_UA: &str = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36";

#[derive(Clone, Debug, Default)]
pub struct ProbeResult {
    pub url: String,
    pub final_url: String,
    pub status: u16,
    pub size: Option<u64>,
    pub accept_ranges: bool,
    pub etag: Option<String>,
    pub last_modified: Option<String>,
    pub content_type: Option<String>,
    pub ttfb: Option<f64>,
    pub single_speed: Option<f64>,
    pub server_checksum: Option<String>,
    pub filename: Option<String>,
    pub needs_auth: bool,
    pub ssl_error: bool,
    pub note: String,
}

impl ProbeResult {
    pub fn can_parallel(&self) -> bool {
        self.accept_ranges && self.size.unwrap_or(0) > 0
    }

    pub fn to_json(&self) -> Value {
        json!({
            "type": "probe",
            "url": self.url,
            "final_url": self.final_url,
            "status": self.status,
            "size": self.size,
            "accept_ranges": self.accept_ranges,
            "etag": self.etag,
            "last_modified": self.last_modified,
            "content_type": self.content_type,
            "ttfb": self.ttfb,
            "single_speed": self.single_speed,
            "can_parallel": self.can_parallel(),
            "filename": self.filename,
            "needs_auth": self.needs_auth,
            "ssl_error": self.ssl_error,
            "note": self.note,
        })
    }
}

fn ssl_hint() -> String {
    "HTTPS 证书校验失败：连接被换成了不受信任的证书。常见原因是本机代理 / 杀毒软件在做 HTTPS 拦截（证书链里出现自签证书）。两个办法：① 把该站点设为代理直连，或关掉代理的 TUN 模式；② 确认站点可信后，勾选「忽略证书校验」再试。".to_string()
}

pub fn build_headers(user: &[(String, String)]) -> HeaderMap {
    let mut h = HeaderMap::new();
    h.insert(USER_AGENT, HeaderValue::from_static(DEFAULT_UA));
    for (k, v) in user {
        if v.is_empty() {
            continue;
        }
        if let (Ok(name), Ok(value)) = (
            HeaderName::from_bytes(k.as_bytes()),
            HeaderValue::from_str(v),
        ) {
            h.insert(name, value);
        }
    }
    h.insert(ACCEPT_ENCODING, HeaderValue::from_static("identity"));
    h
}

fn is_tls_error(e: &reqwest::Error) -> bool {
    let mut text = e.to_string();
    let mut src: Option<&(dyn std::error::Error + 'static)> = std::error::Error::source(e);
    while let Some(s) = src {
        text.push(' ');
        text.push_str(&s.to_string());
        src = s.source();
    }
    let t = text.to_lowercase();
    t.contains("certificate")
        || t.contains("self-signed")
        || t.contains("unknown issuer")
        || t.contains("tls")
        || t.contains("ssl")
        || t.contains("handshake")
}

fn header_str<'a>(h: &'a HeaderMap, name: reqwest::header::HeaderName) -> Option<&'a str> {
    h.get(name).and_then(|v| v.to_str().ok())
}

fn fill_meta(res: &mut ProbeResult, headers: &HeaderMap) {
    if let Some(ar) = header_str(headers, ACCEPT_RANGES) {
        if ar.to_lowercase().contains("bytes") {
            res.accept_ranges = true;
        }
    }
    if res.size.is_none() {
        if let Some(cl) = header_str(headers, CONTENT_LENGTH) {
            if let Ok(n) = cl.trim().parse::<u64>() {
                res.size = Some(n);
            }
        }
    }
    if res.etag.is_none() {
        res.etag = header_str(headers, ETAG).map(str::to_string);
    }
    if res.last_modified.is_none() {
        res.last_modified = header_str(headers, LAST_MODIFIED).map(str::to_string);
    }
    if res.content_type.is_none() {
        res.content_type = header_str(headers, CONTENT_TYPE).map(str::to_string);
    }
    if res.filename.is_none() {
        if let Some(cd) = headers.get(CONTENT_DISPOSITION) {
            res.filename = parse_content_disposition(cd.as_bytes());
        }
    }
    if res.server_checksum.is_none() {
        res.server_checksum = headers
            .get("content-md5")
            .or_else(|| headers.get("x-amz-checksum-sha256"))
            .or_else(|| headers.get("digest"))
            .and_then(|v| v.to_str().ok())
            .map(str::to_string);
    }
}

pub fn parse_content_range(v: &str) -> Option<(u64, u64, Option<u64>)> {
    let v = v.trim();
    let rest = v.strip_prefix("bytes")?.trim_start();
    let (range, total) = rest.split_once('/')?;
    let (start, end) = range.split_once('-')?;
    let start: u64 = start.trim().parse().ok()?;
    let end: u64 = end.trim().parse().ok()?;
    let total = if total.trim() == "*" {
        None
    } else {
        total.trim().parse::<u64>().ok()
    };
    Some((start, end, total))
}

async fn read_probe_body(resp: reqwest::Response, probe_bytes: u64) -> u64 {
    use futures_util::StreamExt;
    let mut got = 0u64;
    let mut stream = resp.bytes_stream();
    while let Some(Ok(chunk)) = stream.next().await {
        got += chunk.len() as u64;
        if got >= probe_bytes {
            break;
        }
    }
    got
}

fn diagnose(res: &mut ProbeResult) {
    if res.ssl_error {
        return;
    }
    let ct = res.content_type.as_deref().unwrap_or("").to_lowercase();
    let is_html = ct.starts_with("text/html") || ct.starts_with("application/xhtml");

    if is_login_url(&res.final_url) {
        res.size = None;
        res.accept_ranges = false;
        res.needs_auth = true;
        res.note = "链接需要登录：请求被重定向到了登录页。浏览器能下是因为带着你的登录 Cookie。请按 F12 → Network 找到该请求 → Copy as cURL，把 Cookie 整行填到面板「高级 · 自定义请求头」里再试。".to_string();
        return;
    }

    if res.status == 401 || res.status == 403 {
        res.size = None;
        res.needs_auth = true;
        res.note = format!(
            "无权限（HTTP {}）：链接可能需要 Cookie 或 Referer，也可能签名已过期。可在「高级 · 自定义请求头」里补上再试。",
            res.status
        );
        return;
    }

    if res.size.is_some() {
        return;
    }

    if is_html {
        res.note = "返回的是网页而不是文件：这个地址多半是分享页/详情页，不是文件直链。请在页面上右键文件选「复制下载链接」再试。".to_string();
        return;
    }

    if res.status >= 400 {
        res.note = format!("服务器返回 HTTP {}，拿不到文件。", res.status);
        return;
    }

    let tail = if res.note.is_empty() {
        String::new()
    } else {
        format!("（探测记录：{}）", res.note)
    };
    res.note = format!("服务器既没返回文件大小，也不支持 Range，无法确认长度。{tail}");
}

pub async fn probe(client: &Client, url: &str, user_headers: &[(String, String)]) -> ProbeResult {
    let h = build_headers(user_headers);
    let mut res = ProbeResult {
        url: url.to_string(),
        final_url: url.to_string(),
        ..Default::default()
    };

    // 1) HEAD
    let head_ok;
    match client
        .head(url)
        .headers(h.clone())
        .timeout(Duration::from_secs(20))
        .send()
        .await
    {
        Ok(r) => {
            res.status = r.status().as_u16();
            res.final_url = r.url().to_string();
            if res.status < 400 {
                head_ok = true;
                fill_meta(&mut res, r.headers());
            } else {
                head_ok = false;
                res.note = format!("HEAD {}", res.status);
            }
        }
        Err(e) => {
            head_ok = false;
            if is_tls_error(&e) {
                res.ssl_error = true;
                res.note = ssl_hint();
            } else {
                res.note = format!("HEAD 失败: {e}");
            }
        }
    }

    // 2) Range 探针
    let mut rh = h.clone();
    rh.insert(
        RANGE,
        HeaderValue::from_str(&format!("bytes=0-{}", 256u64 * 1024 - 1)).unwrap(),
    );
    let t0 = Instant::now();
    match client
        .get(url)
        .headers(rh)
        .timeout(Duration::from_secs(20))
        .send()
        .await
    {
        Ok(r) => {
            res.final_url = r.url().to_string();
            let status = r.status().as_u16();
            if status == 206 {
                res.accept_ranges = true;
                res.status = 200;
                if res.note.starts_with("HEAD ") {
                    res.note.clear();
                }
                if let Some(cr) = header_str(r.headers(), reqwest::header::CONTENT_RANGE) {
                    if let Some((_s, _e, total)) = parse_content_range(cr) {
                        if let Some(t) = total {
                            res.size = Some(t);
                        }
                    }
                }
                fill_meta(&mut res, r.headers());
                res.ttfb = Some(t0.elapsed().as_secs_f64());
                let got = read_probe_body(r, 256 * 1024).await;
                let dt = t0.elapsed().as_secs_f64();
                if dt > 0.0 && got > 0 {
                    res.single_speed = Some(got as f64 / dt);
                }
            } else if status == 200 {
                res.accept_ranges = false;
                res.status = 200;
                if res.note.starts_with("HEAD ") {
                    res.note.clear();
                }
                res.ttfb = Some(t0.elapsed().as_secs_f64());
                if res.size.is_none() {
                    if let Some(cl) = header_str(r.headers(), CONTENT_LENGTH) {
                        res.size = cl.trim().parse().ok();
                    }
                }
                if !head_ok {
                    fill_meta(&mut res, r.headers());
                }
                res.note = append_note(&res.note, "服务器忽略 Range");
                let got = read_probe_body(r, 256 * 1024).await;
                let dt = t0.elapsed().as_secs_f64();
                if dt > 0.0 && got > 0 {
                    res.single_speed = Some(got as f64 / dt);
                }
            } else {
                res.status = status;
                if !head_ok {
                    fill_meta(&mut res, r.headers());
                }
                res.note = append_note(&res.note, &format!("Range 探测 HTTP {status}"));
            }
        }
        Err(e) => {
            if is_tls_error(&e) {
                res.ssl_error = true;
                res.note = ssl_hint();
            } else {
                res.note = append_note(&res.note, &format!("Range 探测失败: {e}"));
            }
        }
    }

    diagnose(&mut res);
    res
}

fn append_note(note: &str, add: &str) -> String {
    if note.is_empty() {
        add.to_string()
    } else {
        format!("{note}; {add}")
    }
}
