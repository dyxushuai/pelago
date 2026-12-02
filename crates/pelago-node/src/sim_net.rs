//! Simulated `turmoil` TCP stream wrapper with 64 KiB socket send-buffer capping and optional
//! shared per-link bandwidth throttling for deterministic slow-link simulation.

use std::io;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::time::{Instant, Sleep};
use turmoil::net::TcpStream;

const MAX_SEGMENT_WRITE: usize = 64 << 10;

/// Configuration for `turmoil`-simulated outbound peer connections.
#[derive(Clone, Default)]
pub(crate) struct TurmoilNetConfig {
    /// Optional per-link bandwidth cap in bytes/sec shared across all lanes to a peer.
    pub(crate) link_rate_bytes_per_sec: Option<u64>,
}

/// `turmoil::net::TcpStream` wrapper that models kernel send-buffer segmentation (64 KiB max per
/// write) and optional shared-link rate limiting across all connections to the same peer.
pub(crate) struct SimStream {
    inner: TcpStream,
    link_rate_bytes_per_sec: Option<u64>,
    free: Arc<Mutex<Instant>>,
    wait: Option<(Pin<Box<Sleep>>, usize)>,
}

impl SimStream {
    pub(crate) fn new(
        inner: TcpStream,
        link_rate_bytes_per_sec: Option<u64>,
        free: Arc<Mutex<Instant>>,
    ) -> Self {
        Self { inner, link_rate_bytes_per_sec, free, wait: None }
    }
}

impl AsyncRead for SimStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}

impl AsyncWrite for SimStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = &mut *self;
        let max_len = if let Some(rate) = this.link_rate_bytes_per_sec {
            let (sleep, granted) = this.wait.get_or_insert_with(|| {
                let n = buf.len().min(MAX_SEGMENT_WRITE);
                let mut free = this.free.lock().expect("slow link clock lock poisoned");
                *free =
                    (*free).max(Instant::now()) + Duration::from_secs_f64(n as f64 / rate as f64);
                (Box::pin(tokio::time::sleep_until(*free)), n)
            });
            std::task::ready!(sleep.as_mut().poll(cx));
            (*granted).min(buf.len())
        } else {
            buf.len().min(MAX_SEGMENT_WRITE)
        };
        let res = Pin::new(&mut this.inner).poll_write(cx, &buf[..max_len]);
        if res.is_ready() {
            this.wait = None;
        }
        res
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}
