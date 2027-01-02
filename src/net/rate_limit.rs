//! Async token-bucket rate limiter for pacing blob/control traffic.
//!
//! Designed for server-wide upload/download caps shared across remote peer connections.
//! LAN/loopback peers can bypass throttling when configured.

use std::net::IpAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::Mutex;
use tokio::time::sleep;

pub const DEFAULT_PACE_CHUNK_BYTES: usize = 32 * 1024;
pub const HIGH_RATE_PACE_CHUNK_BYTES: usize = 64 * 1024;
const MIN_BURST_BYTES: f64 = 64.0 * 1024.0;
const BURST_FRACTION_OF_RATE: f64 = 0.10;

#[derive(Debug)]
struct TokenBucket {
    tokens: f64,
    last_refill: Instant,
}

#[derive(Debug)]
pub struct RateLimiter {
    bytes_per_sec: f64,
    burst_bytes: f64,
    state: Mutex<TokenBucket>,
}

impl RateLimiter {
    /// Creates a limiter from a KiB/s cap. Returns `None` when `kbps == 0` (unlimited).
    pub fn from_kbps(kbps: u64) -> Option<Arc<Self>> {
        if kbps == 0 {
            return None;
        }
        let bytes_per_sec = (kbps as f64) * 1024.0;
        let burst_bytes = (bytes_per_sec * BURST_FRACTION_OF_RATE).max(MIN_BURST_BYTES);
        Some(Arc::new(Self {
            bytes_per_sec,
            burst_bytes,
            state: Mutex::new(TokenBucket {
                tokens: burst_bytes,
                last_refill: Instant::now(),
            }),
        }))
    }

    /// Returns configured sustained rate in bytes/sec.
    pub fn bytes_per_sec(&self) -> f64 {
        self.bytes_per_sec
    }

    /// Returns configured burst ceiling in bytes.
    pub fn burst_bytes(&self) -> f64 {
        self.burst_bytes
    }

    /// Reserves `bytes` from the bucket, sleeping as needed to preserve the global rate.
    /// The lock is held only to compute/reserve time; sleeping happens outside the lock.
    pub async fn acquire(&self, bytes: usize) {
        if bytes == 0 {
            return;
        }
        let mut remaining = bytes as f64;
        while remaining > 0.0 {
            let wait = {
                let mut st = self.state.lock().await;
                let now = Instant::now();
                let elapsed = now.duration_since(st.last_refill).as_secs_f64();
                if elapsed > 0.0 {
                    st.tokens = (st.tokens + elapsed * self.bytes_per_sec).min(self.burst_bytes);
                    st.last_refill = now;
                }

                let take = remaining.min(self.burst_bytes).min(st.tokens);
                if take > 0.0 {
                    st.tokens -= take;
                    remaining -= take;
                    None
                } else {
                    // Need more tokens; compute wait for the next needed chunk.
                    let need = remaining.min(self.burst_bytes).max(1.0);
                    let deficit = need - st.tokens;
                    let secs = deficit / self.bytes_per_sec;
                    Some(Duration::from_secs_f64(secs.max(0.001)))
                }
            };

            if let Some(dur) = wait {
                sleep(dur).await;
            }
        }
    }
}

/// Returns the pacing sub-chunk size for a configured rate.
pub fn pace_chunk_bytes(bytes_per_sec: Option<f64>) -> usize {
    match bytes_per_sec {
        Some(rate) if rate >= 5.0 * 1024.0 * 1024.0 => HIGH_RATE_PACE_CHUNK_BYTES,
        _ => DEFAULT_PACE_CHUNK_BYTES,
    }
}

/// Paces `buf` through an optional limiter in sub-chunks, then writes it with `write_fn`.
///
/// The limiter is applied before each sub-chunk write so traffic is smoothed instead of
/// sent as one large burst.
pub async fn write_throttled<W, F, Fut>(
    writer: &mut W,
    buf: &[u8],
    limiter: Option<&Arc<RateLimiter>>,
    mut write_fn: F,
) -> Result<(), String>
where
    F: FnMut(&mut W, &[u8]) -> Fut,
    Fut: std::future::Future<Output = Result<(), String>>,
{
    if buf.is_empty() {
        return Ok(());
    }
    let Some(limiter) = limiter else {
        return write_fn(writer, buf).await;
    };

    let chunk_size = pace_chunk_bytes(Some(limiter.bytes_per_sec()));
    let mut offset = 0usize;
    while offset < buf.len() {
        let end = (offset + chunk_size).min(buf.len());
        let chunk = &buf[offset..end];
        limiter.acquire(chunk.len()).await;
        write_fn(writer, chunk).await?;
        offset = end;
    }
    Ok(())
}

/// Returns true when a peer should be subject to throttling.
pub fn should_throttle(peer: IpAddr, throttle_lan: bool) -> bool {
    if throttle_lan {
        return true;
    }
    !is_lan_or_loopback(peer)
}

/// Classifies loopback/private/link-local/ULA addresses as LAN-like (exempt by default).
pub fn is_lan_or_loopback(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => {
            v4.is_loopback()
                || v4.is_private()
                || v4.is_link_local()
                || v4.is_unspecified()
                || v4.is_broadcast()
        }
        IpAddr::V6(v6) => {
            v6.is_loopback()
                || v6.is_unspecified()
                || is_unique_local_v6(&v6)
                || is_link_local_v6(&v6)
        }
    }
}

fn is_unique_local_v6(v6: &std::net::Ipv6Addr) -> bool {
    // fc00::/7
    (v6.segments()[0] & 0xfe00) == 0xfc00
}

fn is_link_local_v6(v6: &std::net::Ipv6Addr) -> bool {
    // fe80::/10
    (v6.segments()[0] & 0xffc0) == 0xfe80
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

    #[test]
    fn from_kbps_zero_is_unlimited() {
        assert!(RateLimiter::from_kbps(0).is_none());
    }

    #[test]
    fn from_kbps_nonzero_creates_limiter() {
        let limiter = RateLimiter::from_kbps(1024).expect("limiter");
        assert_eq!(limiter.bytes_per_sec(), 1024.0 * 1024.0);
    }

    #[tokio::test]
    async fn acquire_zero_is_noop() {
        let limiter = RateLimiter::from_kbps(1).expect("limiter");
        limiter.acquire(0).await;
    }

    #[tokio::test]
    async fn acquire_small_within_burst_does_not_sleep_long() {
        let limiter = RateLimiter::from_kbps(1024).expect("limiter");
        let start = Instant::now();
        limiter.acquire(16 * 1024).await;
        assert!(start.elapsed() < Duration::from_millis(200));
    }

    #[tokio::test]
    async fn acquire_respects_rate_over_time() {
        // 64 KiB/s, burst 64 KiB min => first 64K immediate, next 64K needs ~1s.
        let limiter = RateLimiter::from_kbps(64).expect("limiter");
        let start = Instant::now();
        limiter.acquire(64 * 1024).await; // burst
        limiter.acquire(32 * 1024).await; // should wait ~0.5s
        let elapsed = start.elapsed();
        assert!(
            elapsed >= Duration::from_millis(350),
            "elapsed too short: {elapsed:?}"
        );
        assert!(
            elapsed < Duration::from_secs(2),
            "elapsed too long: {elapsed:?}"
        );
    }

    #[test]
    fn lan_classification() {
        assert!(is_lan_or_loopback(IpAddr::V4(Ipv4Addr::LOCALHOST)));
        assert!(is_lan_or_loopback(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1))));
        assert!(is_lan_or_loopback(IpAddr::V4(Ipv4Addr::new(172, 16, 5, 1))));
        assert!(is_lan_or_loopback(IpAddr::V4(Ipv4Addr::new(
            192, 168, 1, 9
        ))));
        assert!(is_lan_or_loopback(IpAddr::V4(Ipv4Addr::new(
            169, 254, 1, 2
        ))));
        assert!(!is_lan_or_loopback(IpAddr::V4(Ipv4Addr::new(8, 8, 8, 8))));

        assert!(is_lan_or_loopback(IpAddr::V6(Ipv6Addr::LOCALHOST)));
        assert!(is_lan_or_loopback(IpAddr::V6("fd00::1".parse().unwrap())));
        assert!(is_lan_or_loopback(IpAddr::V6("fe80::1".parse().unwrap())));
        assert!(!is_lan_or_loopback(IpAddr::V6(
            "2606:4700:4700::1111".parse().unwrap()
        )));
    }

    #[test]
    fn should_throttle_respects_lan_flag() {
        let lan = IpAddr::V4(Ipv4Addr::new(192, 168, 1, 2));
        let wan = IpAddr::V4(Ipv4Addr::new(1, 1, 1, 1));
        assert!(!should_throttle(lan, false));
        assert!(should_throttle(lan, true));
        assert!(should_throttle(wan, false));
        assert!(should_throttle(wan, true));
    }

    #[tokio::test]
    async fn write_throttled_no_limiter_writes_once() {
        let mut out: Vec<u8> = Vec::new();
        let buf = vec![1u8; 100_000];
        write_throttled(&mut out, &buf, None, |w, chunk| {
            w.extend_from_slice(chunk);
            async move { Ok::<(), String>(()) }
        })
        .await
        .unwrap();
        assert_eq!(out.len(), buf.len());
    }

    #[tokio::test]
    async fn write_throttled_splits_into_chunks() {
        // 1024 KiB/s => 32 KiB pacing chunks.
        let limiter = RateLimiter::from_kbps(1024).expect("limiter");
        let mut out: Vec<u8> = Vec::new();
        let mut calls = 0usize;
        let buf = vec![7u8; DEFAULT_PACE_CHUNK_BYTES * 2 + 5];
        write_throttled(&mut out, &buf, Some(&limiter), |w, chunk| {
            calls += 1;
            w.extend_from_slice(chunk);
            async move { Ok::<(), String>(()) }
        })
        .await
        .unwrap();
        assert_eq!(out, buf);
        assert_eq!(calls, 3);
    }
}
