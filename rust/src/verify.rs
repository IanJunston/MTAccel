use crate::options::{algo_by_len, hash_supported};
use digest::{Digest, DynDigest};
use md5::Md5;
use sha1::Sha1;
use sha2::{Sha256, Sha512};
use std::fs::File;
use std::io::Read;
use std::path::Path;

pub fn digest_len(algo: &str) -> Option<usize> {
    Some(match algo {
        "md5" => 16,
        "sha1" => 20,
        "sha256" => 32,
        "sha512" => 64,
        _ => return None,
    })
}

fn new_hasher(algo: &str) -> Option<Box<dyn DynDigest>> {
    Some(match algo {
        "md5" => Box::new(Md5::new()),
        "sha1" => Box::new(Sha1::new()),
        "sha256" => Box::new(Sha256::new()),
        "sha512" => Box::new(Sha512::new()),
        _ => return None,
    })
}

pub fn verify_size(path: &Path, expected: Option<u64>) -> (bool, String) {
    let Some(expected) = expected else {
        return (true, String::new());
    };
    match std::fs::metadata(path) {
        Ok(m) if m.len() == expected => (true, String::new()),
        Ok(m) => (
            false,
            format!("大小不符: 实际 {} / 期望 {}", m.len(), expected),
        ),
        Err(e) => (false, format!("无法读取文件: {e}")),
    }
}

/// 顺序读文件算摘要；`on_progress(done, total)` 用于面板进度。
pub fn hash_file(
    path: &Path,
    algo: &str,
    mut on_progress: Option<&mut dyn FnMut(u64, u64)>,
) -> Result<String, String> {
    let mut hasher = new_hasher(algo).ok_or_else(|| format!("不支持的哈希算法: {algo}"))?;
    let total = std::fs::metadata(path).map(|m| m.len()).unwrap_or(0);
    let mut f = File::open(path).map_err(|e| format!("无法读取文件: {e}"))?;
    let mut buf = vec![0u8; 8 * 1024 * 1024];
    let mut done = 0u64;
    loop {
        let n = f.read(&mut buf).map_err(|e| format!("读取失败: {e}"))?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
        done += n as u64;
        if let Some(cb) = on_progress.as_mut() {
            cb(done, total);
        }
    }
    Ok(hex::encode(hasher.finalize()))
}

pub fn verify_hash(
    path: &Path,
    expected: &str,
    algo: &str,
    on_progress: Option<&mut dyn FnMut(u64, u64)>,
) -> (bool, String) {
    let mut exp = expected.trim().to_lowercase();
    let mut algo = algo.trim().to_lowercase();
    if algo.is_empty() {
        algo = "sha256".to_string();
    }
    if let Some((prefix, rest)) = exp.split_once(':') {
        if hash_supported(prefix) || prefix == "blake2b" || prefix == "blake2s" {
            algo = prefix.to_string();
            exp = rest.trim().to_string();
        }
    }
    exp = exp.chars().filter(|c| !c.is_whitespace()).collect();

    let expected_len = digest_len(&algo).map(|n| n * 2).unwrap_or(0);
    if exp.len() != expected_len {
        if let Some(inferred) = algo_by_len(exp.len()) {
            algo = inferred.to_string();
        }
    }

    let actual = match hash_file(path, &algo, on_progress) {
        Ok(v) => v,
        Err(e) => return (false, e),
    };
    if exp.len() != actual.len() {
        return (
            false,
            format!(
                "{} 摘要长度不对: 期望 {} 位，实际 {} 位（是不是把 md5 当成 sha256 了？）",
                algo,
                exp.len(),
                actual.len()
            ),
        );
    }
    if actual.to_lowercase() != exp {
        return (false, format!("{algo} 不符: 实际 {actual}"));
    }
    (true, format!("{algo} 校验通过"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hashes() {
        let dir = std::env::temp_dir().join("mtaccel-rust-test");
        std::fs::create_dir_all(&dir).unwrap();
        let p = dir.join("h.bin");
        std::fs::write(&p, b"hello mtaccel").unwrap();
        let (ok, _) = verify_hash(&p, &"a".repeat(64), "sha256", None);
        assert!(!ok);
        let (ok, _) = verify_hash(&p, &"a".repeat(8), "sha256", None);
        assert!(!ok);
        let (ok, msg) = verify_hash(&p, &"a".repeat(32), "sha256", None);
        assert!(!ok);
        assert!(msg.contains("md5") || msg.contains("不符"));
    }
}
