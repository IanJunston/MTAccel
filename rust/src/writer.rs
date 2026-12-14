use std::fs::OpenOptions;
use std::path::{Path, PathBuf};

/// 目标文件的预分配器，同时作为 worker 句柄工厂。
pub struct PreallocatedFile {
    pub path: PathBuf,
    pub size: u64,
}

impl PreallocatedFile {
    pub fn new(path: &Path, size: u64) -> Self {
        Self {
            path: path.to_path_buf(),
            size,
        }
    }

    /// 返回 true 表示新建/重建，false 表示复用已有同尺寸文件。
    pub fn prepare(&self) -> std::io::Result<bool> {
        if let Ok(m) = std::fs::metadata(&self.path) {
            if m.len() == self.size {
                return Ok(false);
            }
            let _ = std::fs::remove_file(&self.path);
        }
        if let Some(parent) = self.path.parent() {
            let _ = std::fs::create_dir_all(parent);
        }
        let f = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(false)
            .open(&self.path)?;
        f.set_len(self.size)?;
        Ok(true)
    }
}
