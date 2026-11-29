//! Non-blocking watch delivery sink with bounded live-event backpressure.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use tokio::sync::mpsc::{self, error::TryRecvError};

use crate::WatchMessage;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SendLiveError {
    Closed,
    SlowConsumer,
}

/// Non-blocking sender into a gRPC watch stream that never drops historical catch-up or
/// control/cancel frames while bounding queued live events for slow-consumer eviction.
#[derive(Clone, Debug)]
pub struct WatchSink {
    tx: mpsc::UnboundedSender<(WatchMessage, bool)>,
    live_queued: Arc<AtomicUsize>,
    max_live_queued: usize,
    failed: Arc<AtomicBool>,
}

impl WatchSink {
    /// Returns `true` once this watch stream has been terminated with a [`WatchMessage::StreamError`].
    #[must_use]
    pub fn is_failed(&self) -> bool {
        self.failed.load(Ordering::Acquire)
    }

    pub(crate) fn fail(&self, reason: String) {
        if !self.failed.swap(true, Ordering::AcqRel) {
            let _ = self.tx.send((WatchMessage::StreamError { reason }, false));
        }
    }

    pub(crate) fn send_control(&self, msg: WatchMessage) -> bool {
        if self.is_failed() {
            return false;
        }
        self.tx.send((msg, false)).is_ok()
    }

    pub(crate) fn send_live(&self, msg: WatchMessage) -> Result<(), SendLiveError> {
        if self.is_failed() {
            return Err(SendLiveError::Closed);
        }
        if self.live_queued.load(Ordering::Acquire) >= self.max_live_queued {
            return Err(SendLiveError::SlowConsumer);
        }
        self.live_queued.fetch_add(1, Ordering::AcqRel);
        if self.tx.send((msg, true)).is_err() {
            self.live_queued.fetch_sub(1, Ordering::AcqRel);
            return Err(SendLiveError::Closed);
        }
        Ok(())
    }
}

/// Receiving half paired with [`WatchSink`].
#[derive(Debug)]
pub struct WatchReceiver {
    rx: mpsc::UnboundedReceiver<(WatchMessage, bool)>,
    live_queued: Arc<AtomicUsize>,
}

impl WatchReceiver {
    /// Awaits the next [`WatchMessage`], returning `None` when all senders drop.
    pub async fn recv(&mut self) -> Option<WatchMessage> {
        let (msg, is_live) = self.rx.recv().await?;
        if is_live {
            self.live_queued.fetch_sub(1, Ordering::AcqRel);
        }
        Some(msg)
    }

    /// Attempts to receive the next [`WatchMessage`] without awaiting.
    ///
    /// # Errors
    ///
    /// Returns [`TryRecvError`] if no message is queued or all senders have dropped.
    pub fn try_recv(&mut self) -> Result<WatchMessage, TryRecvError> {
        let (msg, is_live) = self.rx.try_recv()?;
        if is_live {
            self.live_queued.fetch_sub(1, Ordering::AcqRel);
        }
        Ok(msg)
    }

    /// Polls for the next [`WatchMessage`] for stream adapters without spawning a forwarder task.
    pub fn poll_recv(
        &mut self,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<WatchMessage>> {
        match self.rx.poll_recv(cx) {
            std::task::Poll::Ready(Some((msg, is_live))) => {
                if is_live {
                    self.live_queued.fetch_sub(1, Ordering::AcqRel);
                }
                std::task::Poll::Ready(Some(msg))
            }
            std::task::Poll::Ready(None) => std::task::Poll::Ready(None),
            std::task::Poll::Pending => std::task::Poll::Pending,
        }
    }
}

/// Creates a paired [`WatchSink`] and [`WatchReceiver`] bounding live-event backlog to
/// `max_live_queued.max(1)` messages before evicting slow consumers with [`WatchMessage::StreamError`].
#[must_use]
pub fn watch_channel(max_live_queued: usize) -> (WatchSink, WatchReceiver) {
    let (tx, rx) = mpsc::unbounded_channel();
    let live_queued = Arc::new(AtomicUsize::new(0));
    (
        WatchSink {
            tx,
            live_queued: Arc::clone(&live_queued),
            max_live_queued: max_live_queued.max(1),
            failed: Arc::new(AtomicBool::new(false)),
        },
        WatchReceiver { rx, live_queued },
    )
}
