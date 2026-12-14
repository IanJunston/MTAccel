use std::time::{Duration, Instant};
use tokio::sync::Mutex;

struct Inner {
    rate: f64,
    tokens: f64,
    last: Instant,
}

/// 全局令牌桶：所有连接共享，支持任意 rate / 单次读取块大小。
pub struct TokenBucket {
    inner: Mutex<Inner>,
}

impl TokenBucket {
    pub fn new(rate: f64) -> Self {
        let rate = rate.max(1.0);
        Self {
            inner: Mutex::new(Inner {
                rate,
                tokens: rate.min(256.0 * 1024.0),
                last: Instant::now(),
            }),
        }
    }

    pub async fn set_rate(&self, rate: f64) {
        let rate = rate.max(1.0);
        let mut g = self.inner.lock().await;
        g.rate = rate;
        g.tokens = g.tokens.min(rate);
    }

    /// 消耗 n 字节额度。n 大于桶容量时先欠账、按缺口睡眠，不会死循环。
    pub async fn consume(&self, mut n: u64) {
        while n > 0 {
            let sleep_for = {
                let mut g = self.inner.lock().await;
                let now = Instant::now();
                g.tokens =
                    (g.tokens + now.duration_since(g.last).as_secs_f64() * g.rate).min(g.rate);
                g.last = now;
                if g.tokens > 0.0 {
                    let take = g.tokens.min(n as f64);
                    g.tokens -= take;
                    n -= take.round() as u64;
                }
                if n > 0 {
                    Duration::from_secs_f64((n as f64 / g.rate).min(0.2))
                } else {
                    Duration::ZERO
                }
            };
            if sleep_for > Duration::ZERO {
                tokio::time::sleep(sleep_for).await;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn below_chunk_size_does_not_hang() {
        let b = TokenBucket::new(100.0 * 1024.0);
        let t0 = Instant::now();
        tokio::time::timeout(Duration::from_secs(8), b.consume(300 * 1024))
            .await
            .expect("consume must finish");
        assert!(t0.elapsed() >= Duration::from_secs(1));
        assert!(t0.elapsed() < Duration::from_secs(6));
    }
}
