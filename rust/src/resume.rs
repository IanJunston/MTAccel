use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};

pub const SIDECAR_SUFFIX: &str = ".json";
pub const STATE_VERSION: u32 = 1;

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Meta {
    pub size: u64,
    pub chunk_size: u64,
    pub total_chunks: usize,
    #[serde(default)]
    pub etag: Option<String>,
    #[serde(default)]
    pub last_modified: Option<String>,
    #[serde(default)]
    pub final_url: Option<String>,
    #[serde(default)]
    pub saved_at: f64,
}

#[derive(Serialize, Deserialize)]
struct Sidecar {
    version: u32,
    meta: Meta,
    done: String,
}

#[derive(Clone, Debug)]
pub struct ResumeState {
    pub part_path: PathBuf,
    pub meta: Meta,
    pub done_bits: String,
}

impl ResumeState {
    pub fn sidecar_path(part: &Path) -> PathBuf {
        let mut s = part.as_os_str().to_os_string();
        s.push(SIDECAR_SUFFIX);
        PathBuf::from(s)
    }

    pub fn load(part: &Path) -> Option<Self> {
        let sidecar = Self::sidecar_path(part);
        if !part.exists() || !sidecar.exists() {
            return None;
        }
        let text = std::fs::read_to_string(&sidecar).ok()?;
        let data: Sidecar = serde_json::from_str(&text).ok()?;
        if data.version != STATE_VERSION {
            return None;
        }
        Some(Self {
            part_path: part.to_path_buf(),
            meta: data.meta,
            done_bits: data.done,
        })
    }

    pub fn save(&mut self, meta: &Meta, done: &[bool]) -> std::io::Result<()> {
        self.meta = meta.clone();
        self.done_bits = done.iter().map(|d| if *d { '1' } else { '0' }).collect();
        let sidecar = Self::sidecar_path(&self.part_path);
        let tmp = PathBuf::from(format!("{}.tmp", sidecar.display()));
        let payload = Sidecar {
            version: STATE_VERSION,
            meta: self.meta.clone(),
            done: self.done_bits.clone(),
        };
        let text = serde_json::to_string(&payload)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
        std::fs::write(&tmp, text)?;
        std::fs::rename(tmp, sidecar)
    }

    pub fn remove(&self) {
        let _ = std::fs::remove_file(Self::sidecar_path(&self.part_path));
        let _ = std::fs::remove_file(format!(
            "{}.tmp",
            Self::sidecar_path(&self.part_path).display()
        ));
    }

    pub fn compatible(
        &self,
        size: u64,
        chunk_size: u64,
        total_chunks: usize,
        etag: Option<&str>,
        last_modified: Option<&str>,
    ) -> bool {
        let m = &self.meta;
        if m.size != size || m.chunk_size != chunk_size || self.done_bits.len() != total_chunks {
            return false;
        }
        if let (Some(old), Some(new)) = (m.etag.as_deref(), etag) {
            if !old.is_empty() && old != new {
                return false;
            }
        }
        if m.etag.as_deref().unwrap_or("").is_empty() {
            if let (Some(old), Some(new)) = (m.last_modified.as_deref(), last_modified) {
                if !old.is_empty() && old != new {
                    return false;
                }
            }
        }
        true
    }

    pub fn done_list(&self) -> Vec<bool> {
        self.done_bits.chars().map(|c| c == '1').collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compatible_rules() {
        let rs = ResumeState {
            part_path: PathBuf::from("x.part"),
            meta: Meta {
                size: 10,
                chunk_size: 4,
                total_chunks: 3,
                etag: Some("\"a\"".into()),
                last_modified: None,
                final_url: None,
                saved_at: 0.0,
            },
            done_bits: "101".into(),
        };
        assert!(rs.compatible(10, 4, 3, Some("\"a\""), None));
        assert!(!rs.compatible(10, 4, 3, Some("\"b\""), None));
        assert!(!rs.compatible(11, 4, 3, Some("\"a\""), None));
        assert_eq!(rs.done_list(), vec![true, false, true]);
    }
}
