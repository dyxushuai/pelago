//! Concurrency primitives abstracted over `std` and `shuttle` for deterministic
//! interleaving exploration when built with `--features shuttle`.

#[cfg(feature = "shuttle")]
pub(crate) use shuttle::{
    sync::{
        Arc, Condvar, Mutex, RwLock,
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    thread,
};
#[cfg(not(feature = "shuttle"))]
pub(crate) use std::{
    sync::{
        Arc, Mutex, RwLock,
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    thread,
};

use crate::events::DiskDone;

#[cfg(not(test))]
pub(crate) struct JobSender<T>(pub(crate) mpsc::Sender<T>);

#[cfg(not(test))]
impl<T> Clone for JobSender<T> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

#[cfg(not(test))]
impl<T> JobSender<T> {
    #[inline]
    pub(crate) fn unbounded(tx: mpsc::Sender<T>) -> Self {
        Self(tx)
    }

    #[inline]
    pub(crate) fn send(&self, val: T) -> Result<(), mpsc::SendError<T>> {
        self.0.send(val)
    }
}

#[cfg(all(test, not(feature = "shuttle")))]
pub(crate) enum JobSender<T> {
    Std(mpsc::Sender<T>),
    Tokio(tokio::sync::mpsc::UnboundedSender<T>),
}

#[cfg(all(test, not(feature = "shuttle")))]
impl<T> Clone for JobSender<T> {
    fn clone(&self) -> Self {
        match self {
            Self::Std(tx) => Self::Std(tx.clone()),
            Self::Tokio(tx) => Self::Tokio(tx.clone()),
        }
    }
}

#[cfg(all(test, not(feature = "shuttle")))]
impl<T> JobSender<T> {
    pub(crate) fn unbounded(tx: mpsc::Sender<T>) -> Self {
        Self::Std(tx)
    }

    pub(crate) fn tokio_unbounded(tx: tokio::sync::mpsc::UnboundedSender<T>) -> Self {
        Self::Tokio(tx)
    }

    pub(crate) fn send(&self, val: T) -> Result<(), mpsc::SendError<T>> {
        match self {
            Self::Std(tx) => tx.send(val),
            Self::Tokio(tx) => tx.send(val).map_err(|e| mpsc::SendError(e.0)),
        }
    }
}

pub(crate) fn unbounded_job_channel<T>() -> (JobSender<T>, mpsc::Receiver<T>) {
    let (tx, rx) = mpsc::channel();
    (JobSender::unbounded(tx), rx)
}

#[cfg(all(test, feature = "shuttle"))]
pub(crate) enum JobSender<T> {
    Unbounded(mpsc::Sender<T>),
    Bounded(mpsc::SyncSender<T>),
}

#[cfg(all(test, feature = "shuttle"))]
impl<T> Clone for JobSender<T> {
    fn clone(&self) -> Self {
        match self {
            Self::Unbounded(tx) => Self::Unbounded(tx.clone()),
            Self::Bounded(tx) => Self::Bounded(tx.clone()),
        }
    }
}

#[cfg(all(test, feature = "shuttle"))]
impl<T> JobSender<T> {
    pub(crate) fn unbounded(tx: mpsc::Sender<T>) -> Self {
        Self::Unbounded(tx)
    }

    pub(crate) fn bounded(tx: mpsc::SyncSender<T>) -> Self {
        Self::Bounded(tx)
    }

    pub(crate) fn send(&self, val: T) -> Result<(), mpsc::SendError<T>> {
        match self {
            Self::Unbounded(tx) => tx.send(val),
            Self::Bounded(tx) => tx.send(val),
        }
    }
}

#[cfg(not(feature = "shuttle"))]
#[derive(Clone)]
pub(crate) struct DiskDoneTx(tokio::sync::mpsc::UnboundedSender<DiskDone>);

#[cfg(not(feature = "shuttle"))]
pub(crate) struct DiskDoneRx(tokio::sync::mpsc::UnboundedReceiver<DiskDone>);

#[cfg(not(feature = "shuttle"))]
impl DiskDoneTx {
    #[inline]
    pub(crate) fn send(&self, ev: DiskDone) -> Result<(), DiskDone> {
        self.0.send(ev).map_err(|e| e.0)
    }
}

#[cfg(not(feature = "shuttle"))]
impl DiskDoneRx {
    #[inline]
    pub(crate) fn try_recv(&mut self) -> Result<DiskDone, tokio::sync::mpsc::error::TryRecvError> {
        self.0.try_recv()
    }

    #[inline]
    pub(crate) async fn recv(&mut self) -> Option<DiskDone> {
        self.0.recv().await
    }
}

#[cfg(not(feature = "shuttle"))]
pub(crate) fn disk_done_channel() -> (DiskDoneTx, DiskDoneRx) {
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
    (DiskDoneTx(tx), DiskDoneRx(rx))
}

#[cfg(feature = "shuttle")]
mod shuttle_done {
    use std::collections::VecDeque;
    use std::task::{Poll, Waker};

    use super::{Arc, Condvar, DiskDone, Mutex, mpsc};

    struct DoneState {
        queue: VecDeque<DiskDone>,
        cap: Option<usize>,
        senders: usize,
        rx_dropped: bool,
        waker: Option<Waker>,
    }

    struct DoneInner {
        state: Mutex<DoneState>,
        not_empty: Condvar,
        not_full: Condvar,
    }

    pub(crate) struct DiskDoneTx {
        inner: Arc<DoneInner>,
    }

    pub(crate) struct DiskDoneRx {
        inner: Arc<DoneInner>,
    }

    impl Clone for DiskDoneTx {
        fn clone(&self) -> Self {
            let mut guard = self.inner.state.lock().expect("disk_done lock poisoned");
            guard.senders += 1;
            drop(guard);
            Self { inner: Arc::clone(&self.inner) }
        }
    }

    impl Drop for DiskDoneTx {
        fn drop(&mut self) {
            let mut guard = self.inner.state.lock().expect("disk_done lock poisoned");
            guard.senders -= 1;
            let last = guard.senders == 0;
            let waker = if last { guard.waker.take() } else { None };
            drop(guard);
            if last {
                self.inner.not_empty.notify_all();
                if let Some(w) = waker {
                    w.wake();
                }
            }
        }
    }

    impl Drop for DiskDoneRx {
        fn drop(&mut self) {
            let mut guard = self.inner.state.lock().expect("disk_done lock poisoned");
            guard.rx_dropped = true;
            guard.queue.clear();
            drop(guard);
            self.inner.not_full.notify_all();
        }
    }

    impl DiskDoneTx {
        pub(crate) fn send(&self, ev: DiskDone) -> Result<(), DiskDone> {
            let mut guard = self.inner.state.lock().expect("disk_done lock poisoned");
            while guard.cap.is_some_and(|c| guard.queue.len() >= c) && !guard.rx_dropped {
                guard = self.inner.not_full.wait(guard).expect("disk_done lock poisoned");
            }
            if guard.rx_dropped {
                return Err(ev);
            }
            guard.queue.push_back(ev);
            let waker = guard.waker.take();
            drop(guard);
            self.inner.not_empty.notify_one();
            if let Some(w) = waker {
                w.wake();
            }
            Ok(())
        }
    }

    impl DiskDoneRx {
        pub(crate) fn try_recv(&mut self) -> Result<DiskDone, mpsc::TryRecvError> {
            let mut guard = self.inner.state.lock().expect("disk_done lock poisoned");
            if let Some(ev) = guard.queue.pop_front() {
                let wake_full = guard.cap.is_some();
                drop(guard);
                if wake_full {
                    self.inner.not_full.notify_one();
                }
                Ok(ev)
            } else if guard.senders == 0 {
                Err(mpsc::TryRecvError::Disconnected)
            } else {
                Err(mpsc::TryRecvError::Empty)
            }
        }

        #[cfg(test)]
        pub(crate) fn recv_sync(&mut self) -> Option<DiskDone> {
            let mut guard = self.inner.state.lock().expect("disk_done lock poisoned");
            while guard.queue.is_empty() && guard.senders > 0 {
                guard = self.inner.not_empty.wait(guard).expect("disk_done lock poisoned");
            }
            let ev = guard.queue.pop_front();
            let wake_full = ev.is_some() && guard.cap.is_some();
            drop(guard);
            if wake_full {
                self.inner.not_full.notify_one();
            }
            ev
        }

        pub(crate) async fn recv(&mut self) -> Option<DiskDone> {
            std::future::poll_fn(|cx| {
                let mut guard = self.inner.state.lock().expect("disk_done lock poisoned");
                if let Some(ev) = guard.queue.pop_front() {
                    let wake_full = guard.cap.is_some();
                    drop(guard);
                    if wake_full {
                        self.inner.not_full.notify_one();
                    }
                    Poll::Ready(Some(ev))
                } else if guard.senders == 0 {
                    Poll::Ready(None)
                } else {
                    guard.waker = Some(cx.waker().clone());
                    Poll::Pending
                }
            })
            .await
        }
    }

    pub(crate) fn disk_done_channel() -> (DiskDoneTx, DiskDoneRx) {
        with_cap(None)
    }

    #[cfg(test)]
    pub(crate) fn bounded_disk_done_channel(cap: usize) -> (DiskDoneTx, DiskDoneRx) {
        with_cap(Some(cap))
    }

    fn with_cap(cap: Option<usize>) -> (DiskDoneTx, DiskDoneRx) {
        let inner = Arc::new(DoneInner {
            state: Mutex::new(DoneState {
                queue: VecDeque::new(),
                cap,
                senders: 1,
                rx_dropped: false,
                waker: None,
            }),
            not_empty: Condvar::new(),
            not_full: Condvar::new(),
        });
        (DiskDoneTx { inner: Arc::clone(&inner) }, DiskDoneRx { inner })
    }
}

#[cfg(all(test, feature = "shuttle"))]
pub(crate) use shuttle_done::bounded_disk_done_channel;
#[cfg(feature = "shuttle")]
pub(crate) use shuttle_done::{DiskDoneRx, DiskDoneTx, disk_done_channel};
