use percent_encoding::percent_decode_str;
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

/// URL 最后一段作为默认文件名，去掉查询串残留。
pub fn guess_name(url: &str) -> String {
    let raw = url::Url::parse(url)
        .ok()
        .and_then(|u| {
            u.path_segments()
                .and_then(|mut s| s.next_back().map(|x| x.to_string()))
        })
        .unwrap_or_default();
    let decoded = percent_decode_str(raw.split('?').next().unwrap_or(""))
        .decode_utf8_lossy()
        .to_string();
    let name = decoded.trim();
    if name.is_empty() {
        "download.bin".to_string()
    } else {
        name.to_string()
    }
}

/// 清洗服务器给的文件名：只保留单段，替换 Windows 非法字符。
pub fn safe_filename(name: Option<&str>) -> Option<String> {
    let name = name?.trim();
    if name.is_empty() {
        return None;
    }
    let mut base = name.replace('\\', "/");
    base = base.rsplit('/').next().unwrap_or("").to_string();
    let cleaned: String = base
        .chars()
        .map(|c| match c {
            '<' | '>' | ':' | '"' | '/' | '\\' | '|' | '?' | '*' => '_',
            c if (c as u32) < 0x20 => '_',
            c => c,
        })
        .collect();
    let cleaned = cleaned
        .trim_matches(|c: char| c == ' ' || c == '.')
        .to_string();
    if cleaned.is_empty() || cleaned == "." || cleaned == ".." {
        return None;
    }
    if cleaned.chars().count() > 180 {
        let p = Path::new(&cleaned);
        let stem = p.file_stem().and_then(|s| s.to_str()).unwrap_or("file");
        let ext = p.extension().and_then(|s| s.to_str()).unwrap_or("");
        let keep = 180usize.saturating_sub(ext.len() + 1);
        let stem: String = stem.chars().take(keep).collect();
        return Some(if ext.is_empty() {
            stem
        } else {
            format!("{stem}.{ext}")
        });
    }
    Some(cleaned)
}

/// 从 Content-Disposition 里取文件名，兼容 `filename*=UTF-8''...`。
pub fn parse_content_disposition(bytes: &[u8]) -> Option<String> {
    if bytes.is_empty() {
        return None;
    }
    let lower: Vec<u8> = bytes.iter().map(|b| b.to_ascii_lowercase()).collect();

    if let Some(pos) = find_sub(&lower, b"filename*=") {
        let rest = &bytes[pos + 10..];
        let value = take_header_value(rest);
        let value = trim_quotes(value);
        if let Ok(text) = std::str::from_utf8(value) {
            if let Some((_charset, encoded)) = text.split_once("''") {
                let out = percent_decode_str(encoded).collect::<Vec<u8>>();
                return Some(String::from_utf8_lossy(&out).to_string());
            }
            return Some(percent_decode_str(text).decode_utf8_lossy().to_string());
        }
        let out = percent_decode_str(&String::from_utf8_lossy(value)).collect::<Vec<u8>>();
        return Some(String::from_utf8_lossy(&out).to_string());
    }

    if let Some(pos) = find_sub(&lower, b"filename=") {
        let rest = &bytes[pos + 9..];
        let value = trim_quotes(take_header_value(rest));
        // 头部若是裸 UTF-8 字节就直接用；否则按 latin-1 丢失非法字节
        return Some(String::from_utf8_lossy(value).to_string());
    }
    None
}

fn find_sub(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack.windows(needle.len()).position(|w| w == needle)
}

fn take_header_value(rest: &[u8]) -> &[u8] {
    let end = rest
        .iter()
        .position(|&b| b == b';' || b == b'\r' || b == b'\n')
        .unwrap_or(rest.len());
    let v = &rest[..end];
    let start = v
        .iter()
        .position(|b| !b.is_ascii_whitespace())
        .unwrap_or(v.len());
    let v = &v[start..];
    let end = v
        .iter()
        .rposition(|b| !b.is_ascii_whitespace())
        .map(|i| i + 1)
        .unwrap_or(0);
    &v[..end]
}

fn trim_quotes(v: &[u8]) -> &[u8] {
    let mut v = v;
    if v.len() >= 2 && v[0] == b'"' && v[v.len() - 1] == b'"' {
        v = &v[1..v.len() - 1];
    }
    v
}

pub fn is_login_url(url: &str) -> bool {
    const HINTS: &[&str] = &[
        "passport",
        "/login",
        "signin",
        "sign_in",
        "/sso/",
        "oauth",
        "auth/login",
        "login.microsoftonline",
        "accounts.google.com",
        "login.live.com",
    ];
    let u = url.to_lowercase();
    HINTS.iter().any(|h| u.contains(h))
}

pub fn human_size(n: Option<f64>) -> String {
    let Some(n) = n else { return "-".to_string() };
    if !n.is_finite() {
        return "-".to_string();
    }
    let units = ["B", "KB", "MB", "GB", "TB"];
    let mut v = n.max(0.0);
    let mut i = 0;
    while v >= 1024.0 && i < units.len() - 1 {
        v /= 1024.0;
        i += 1;
    }
    if i == 0 {
        format!("{} B", v.round() as u64)
    } else {
        format!("{v:.2} {}", units[i])
    }
}

pub fn human_speed(n: Option<f64>) -> String {
    match n {
        Some(v) if v > 0.0 => format!("{}/s", human_size(Some(v))),
        _ => "-".to_string(),
    }
}

pub fn human_eta(secs: Option<f64>) -> String {
    let Some(s) = secs else {
        return "--:--".to_string();
    };
    if !s.is_finite() || s < 0.0 {
        return "--:--".to_string();
    }
    let total = s as u64;
    let h = total / 3600;
    let m = (total % 3600) / 60;
    let sec = total % 60;
    if h > 0 {
        format!("{h}:{m:02}:{sec:02}")
    } else {
        format!("{m:02}:{sec:02}")
    }
}

pub fn epoch_f64() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs_f64())
        .unwrap_or(0.0)
}

/// Windows `canonicalize` 会返回 `\\?\C:\...` 前缀；展示和路径比较前去掉它。
pub fn clean_path(p: std::path::PathBuf) -> std::path::PathBuf {
    #[cfg(windows)]
    {
        let s = p.to_string_lossy();
        if let Some(rest) = s.strip_prefix(r"\\?\UNC\") {
            return std::path::PathBuf::from(format!(r"\\{rest}"));
        }
        if let Some(rest) = s.strip_prefix(r"\\?\") {
            return std::path::PathBuf::from(rest);
        }
    }
    p
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names() {
        assert_eq!(guess_name("https://x/y/a%20b.iso?x=1"), "a b.iso");
        assert_eq!(
            safe_filename(Some(r"C:\evil\..\x.txt")).as_deref(),
            Some("x.txt")
        );
        assert_eq!(safe_filename(Some("../..")), None);
        assert_eq!(
            safe_filename(Some("a<b>c.bin")).as_deref(),
            Some("a_b_c.bin")
        );
    }

    #[test]
    fn cd() {
        assert_eq!(
            parse_content_disposition(br#"attachment; filename="real name.bin""#).as_deref(),
            Some("real name.bin")
        );
        assert_eq!(
            parse_content_disposition(b"attachment; filename*=UTF-8''%E4%B8%AD%E6%96%87.bin")
                .as_deref(),
            Some("中文.bin")
        );
    }
}
