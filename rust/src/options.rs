use std::time::Duration;

/// 下载引擎配置，默认值与 Python 版保持一致。
#[derive(Clone, Debug)]
pub struct Options {
    pub chunk_size: Option<u64>,
    pub max_concurrency: usize,
    pub speed_limit: Option<u64>, // bytes/s
    pub retries: u32,
    pub verify_hash: Option<String>,
    pub verify_algo: String,
    pub ramp_window: Duration,
    pub min_gain: f64,
    pub progress_interval: Duration,
    pub insecure: bool,
    pub auto_name: bool,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            chunk_size: None,
            max_concurrency: 32,
            speed_limit: None,
            retries: 4,
            verify_hash: None,
            verify_algo: "sha256".to_string(),
            ramp_window: Duration::from_secs(2),
            min_gain: 0.15,
            progress_interval: Duration::from_millis(200),
            insecure: false,
            auto_name: false,
        }
    }
}

/// 解析 "8M" / "1.5GB" / "1024" 这类大小。
pub fn parse_size(s: &str) -> Option<u64> {
    let t = s.trim().to_uppercase();
    if t.is_empty() {
        return None;
    }
    let idx = t
        .find(|c: char| !c.is_ascii_digit() && c != '.')
        .unwrap_or(t.len());
    let num: f64 = t[..idx].parse().ok()?;
    if !num.is_finite() || num < 0.0 {
        return None;
    }
    let unit = t[idx..].trim();
    let mult: f64 = match unit {
        "" | "B" => 1.0,
        "K" | "KB" => 1024.0,
        "M" | "MB" => 1024.0 * 1024.0,
        "G" | "GB" => 1024.0 * 1024.0 * 1024.0,
        "T" | "TB" => 1024.0 * 1024.0 * 1024.0 * 1024.0,
        _ => return None,
    };
    Some((num * mult) as u64)
}

pub const HASH_PREFIXES: &[&str] = &["md5", "sha1", "sha256", "sha512", "blake2b", "blake2s"];
pub const HEX_ALGOS: &[(&str, usize)] =
    &[("md5", 32), ("sha1", 40), ("sha256", 64), ("sha512", 128)];

pub fn algo_by_len(len: usize) -> Option<&'static str> {
    HEX_ALGOS.iter().find(|(_, n)| *n == len).map(|(a, _)| *a)
}

/// 解析面板传入的校验值：支持 `sha256:...` 前缀和按摘要长度推断。
pub fn parse_verify(raw: Option<&str>, algo: Option<&str>) -> (Option<String>, String) {
    let mut raw = raw.unwrap_or("").trim().to_string();
    let mut algo = algo.unwrap_or("sha256").trim().to_lowercase();
    if algo.is_empty() {
        algo = "sha256".to_string();
    }
    if raw.is_empty() {
        return (None, algo);
    }

    if let Some((prefix, rest)) = raw.split_once(':') {
        let p = prefix.trim().to_lowercase();
        if HASH_PREFIXES.contains(&p.as_str()) {
            algo = p;
            raw = rest.trim().to_string();
        }
    } else {
        let compact: String = raw.chars().filter(|c| !c.is_whitespace()).collect();
        if let Some(inferred) = algo_by_len(compact.len()) {
            algo = inferred.to_string();
        }
    }

    raw = raw.chars().filter(|c| !c.is_whitespace()).collect();
    if !hash_supported(&algo) {
        algo = "sha256".to_string();
    }
    let value = if raw.is_empty() { None } else { Some(raw) };
    (value, algo)
}

pub fn hash_supported(algo: &str) -> bool {
    matches!(algo, "md5" | "sha1" | "sha256" | "sha512")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sizes() {
        assert_eq!(parse_size("8M"), Some(8 * 1024 * 1024));
        assert_eq!(parse_size("1.5 MB"), Some(1024 * 1024 + 512 * 1024));
        assert_eq!(parse_size("1024"), Some(1024));
        assert_eq!(parse_size("wat"), None);
    }

    #[test]
    fn verify_forms() {
        let (v, a) = parse_verify(Some("sha256:abc"), Some("sha256"));
        assert_eq!((v.as_deref(), a.as_str()), (Some("abc"), "sha256"));
        let (v, a) = parse_verify(Some("a".repeat(32).as_str()), Some("sha256"));
        assert_eq!((v.unwrap().len(), a.as_str()), (32, "md5"));
    }
}
