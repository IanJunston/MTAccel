pub const MIN_CHUNK: u64 = 4 * 1024 * 1024;
pub const MAX_CHUNK: u64 = 64 * 1024 * 1024;
pub const DEFAULT_CHUNK: u64 = 8 * 1024 * 1024;
pub const MAX_CHUNKS: u64 = 4096;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Chunk {
    pub index: usize,
    pub start: u64,
    pub end: u64, // inclusive
}

impl Chunk {
    pub fn len(&self) -> u64 {
        self.end.saturating_sub(self.start) + 1
    }
}

pub fn choose_chunk_size(size: u64, max_concurrency: usize, preferred: u64) -> u64 {
    if size == 0 {
        return preferred;
    }
    let target = ((max_concurrency as u64) * 4).clamp(8, MAX_CHUNKS);
    let ideal = size / target;
    let mut cs = ideal.clamp(MIN_CHUNK, MAX_CHUNK);
    // 文件特别小：允许降到 1MB，尽量保证至少 4 块
    while cs > MIN_CHUNK && size.div_ceil(cs) < 4 {
        cs /= 2;
    }
    while size.div_ceil(cs) > MAX_CHUNKS {
        cs *= 2;
    }
    // 小文件不必按 4MB 起分：直接按文件大小一块，展示和 sidecar 都更准确
    cs = cs.min(size.max(1));
    cs.max(1)
}

pub fn plan(size: u64, chunk_size: u64) -> Vec<Chunk> {
    if size == 0 || chunk_size == 0 {
        return Vec::new();
    }
    let n = size.div_ceil(chunk_size);
    let mut out = Vec::with_capacity(n as usize);
    for i in 0..n {
        let start = i * chunk_size;
        let end = (start + chunk_size).min(size) - 1;
        out.push(Chunk {
            index: i as usize,
            start,
            end,
        });
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sizes() {
        assert_eq!(choose_chunk_size(0, 32, DEFAULT_CHUNK), DEFAULT_CHUNK);
        let cs = choose_chunk_size(200 * 1024 * 1024, 32, DEFAULT_CHUNK);
        assert!((MIN_CHUNK..=MAX_CHUNK).contains(&cs));
        let chunks = plan(200 * 1024 * 1024, cs);
        assert!(chunks.len() >= 4);
        assert_eq!(chunks.last().unwrap().end, 200 * 1024 * 1024 - 1);
    }

    #[test]
    fn small_file_uses_file_size() {
        let cs = choose_chunk_size(3 * 1024 * 1024, 32, DEFAULT_CHUNK);
        assert_eq!(cs, 3 * 1024 * 1024);
        assert_eq!(plan(3 * 1024 * 1024, cs).len(), 1);
    }
}
