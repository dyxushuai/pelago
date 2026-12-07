//! Wire frame definitions for peer-to-peer consensus, snapshot, and learner progress traffic.

use std::future::Future;
use std::io::IoSlice;
use std::net::SocketAddr;
use std::time::Duration;

use bytes::Bytes;
#[cfg(test)]
use bytes::BytesMut;
use quepaxa::Frame;
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt};
use tokio::sync::watch;
use tokio_rustls::client::TlsStream as ClientTlsStream;

use crate::tls::PeerTlsState;

pub(crate) const SNAPSHOT_CHUNK: usize = 32 << 10;

/// Wire frame exchanged between pelago peer nodes over TCP (or TLS / QUIC).
#[derive(Clone, Debug)]
pub(crate) enum PeerFrame {
    /// QuePaxa consensus protocol message (2-segment zero-copy frame).
    Consensus(Frame),
    /// Request the peer's latest node snapshot (`from` is the requester's node ID).
    SnapshotRequest { from: u32 },
    /// Response carrying an encoded node snapshot (`from` is the sender's node ID).
    SnapshotResponse { from: u32, data: Bytes },
    /// Periodic catch-up progress report from a non-voting learner/observer.
    LearnerProgress { from: u32, applied: u64 },
}

/// Stack-framed peer wire message holding an inline `[len][tag][meta]` header plus two zero-copy
/// `Bytes` segments for vectored (`IoSlice` / QUIC chunks) writes without flattening payloads.
#[derive(Clone, Debug)]
pub(crate) struct WireFrame {
    hdr: [u8; 17],
    hdr_len: u8,
    pub(crate) head: Bytes,
    pub(crate) tail: Bytes,
}

impl WireFrame {
    #[inline]
    pub(crate) fn header(&self) -> &[u8] {
        &self.hdr[..self.hdr_len as usize]
    }

    #[inline]
    pub(crate) fn total_len(&self) -> usize {
        self.hdr_len as usize + self.head.len() + self.tail.len()
    }

    #[inline]
    pub(crate) fn body_len(&self) -> usize {
        (self.hdr_len as usize - 4) + self.head.len() + self.tail.len()
    }

    fn build(tag: u8, from: Option<u32>, applied: Option<u64>, frame: Frame) -> Self {
        let (head, tail) = frame.into_parts();
        let extra = if from.is_some() { 4 } else { 0 } + if applied.is_some() { 8 } else { 0 };
        let body_len = 1 + extra + head.len() + tail.len();
        let mut hdr = [0u8; 17];
        hdr[..4].copy_from_slice(
            &u32::try_from(body_len).expect("frame exceeds u32::MAX").to_le_bytes(),
        );
        hdr[4] = tag;
        let mut pos = 5;
        if let Some(id) = from {
            hdr[pos..pos + 4].copy_from_slice(&id.to_le_bytes());
            pos += 4;
        }
        if let Some(a) = applied {
            hdr[pos..pos + 8].copy_from_slice(&a.to_le_bytes());
            pos += 8;
        }
        Self { hdr, hdr_len: pos as u8, head, tail }
    }
}

fn push_segment<'a>(
    seg: &'a [u8],
    rem_off: &mut usize,
    slices: &mut [IoSlice<'a>],
    count: &mut usize,
) {
    if *count >= slices.len() {
        return;
    }
    if *rem_off < seg.len() {
        slices[*count] = IoSlice::new(&seg[*rem_off..]);
        *count += 1;
        *rem_off = 0;
    } else {
        *rem_off -= seg.len();
    }
}

pub(crate) async fn write_all_vectored_timed<S: AsyncWrite + Unpin>(
    stream: &mut S,
    frames: &[WireFrame],
    stall_timeout: Duration,
) -> std::io::Result<()> {
    const MAX_IOV: usize = 64;
    let mut idx = 0;
    let mut offset = 0;
    while idx < frames.len() {
        let mut slices: [IoSlice<'_>; MAX_IOV] = [IoSlice::new(&[]); MAX_IOV];
        let mut count = 0;
        let mut cur_idx = idx;
        let mut cur_off = offset;
        while cur_idx < frames.len() && count < MAX_IOV {
            let f = &frames[cur_idx];
            let mut rem = cur_off;
            push_segment(f.header(), &mut rem, &mut slices, &mut count);
            if !f.head.is_empty() {
                push_segment(&f.head, &mut rem, &mut slices, &mut count);
            }
            if !f.tail.is_empty() {
                push_segment(&f.tail, &mut rem, &mut slices, &mut count);
            }
            cur_idx += 1;
            cur_off = 0;
        }
        if count == 0 {
            idx += 1;
            offset = 0;
            continue;
        }
        let n = tokio::time::timeout(stall_timeout, stream.write_vectored(&slices[..count]))
            .await
            .map_err(|_| {
                std::io::Error::new(std::io::ErrorKind::TimedOut, "peer write timeout")
            })??;
        if n == 0 {
            return Err(std::io::Error::new(std::io::ErrorKind::WriteZero, "short vectored write"));
        }
        let mut remaining = n;
        while remaining > 0 && idx < frames.len() {
            let avail = frames[idx].total_len() - offset;
            if remaining < avail {
                offset += remaining;
                remaining = 0;
            } else {
                remaining -= avail;
                idx += 1;
                offset = 0;
            }
        }
    }
    Ok(())
}

pub(crate) async fn write_all_timed<S: AsyncWrite + Unpin>(
    stream: &mut S,
    mut buf: &[u8],
    stall_timeout: Duration,
) -> std::io::Result<()> {
    const CHUNK: usize = 64 << 10;
    while !buf.is_empty() {
        let chunk_len = buf.len().min(CHUNK);
        let n =
            tokio::time::timeout(stall_timeout, stream.write(&buf[..chunk_len])).await.map_err(
                |_| std::io::Error::new(std::io::ErrorKind::TimedOut, "peer write timeout"),
            )??;
        if n == 0 {
            return Err(std::io::Error::new(std::io::ErrorKind::WriteZero, "short write"));
        }
        buf = &buf[n..];
    }
    Ok(())
}

impl PeerFrame {
    pub(crate) fn into_wire(self) -> WireFrame {
        match self {
            Self::Consensus(frame) => WireFrame::build(1, None, None, frame),
            Self::SnapshotRequest { from } => WireFrame::build(2, Some(from), None, Frame::new()),
            Self::SnapshotResponse { from, data } => {
                WireFrame::build(3, Some(from), None, Frame::from_bytes(data))
            }
            Self::LearnerProgress { from, applied } => {
                WireFrame::build(4, Some(from), Some(applied), Frame::new())
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn encode(&self) -> Bytes {
        let wf = self.clone().into_wire();
        let mut buf = BytesMut::with_capacity(wf.total_len());
        buf.extend_from_slice(wf.header());
        buf.extend_from_slice(&wf.head);
        buf.extend_from_slice(&wf.tail);
        buf.freeze()
    }

    pub(crate) fn decode(raw: Bytes) -> Option<Self> {
        let (&tag, rest) = raw.split_first()?;
        match tag {
            1 => Some(Self::Consensus(Frame::from_bytes(raw.slice(1..)))),
            2 if rest.len() == 4 => {
                let from = u32::from_le_bytes(rest.try_into().ok()?);
                Some(Self::SnapshotRequest { from })
            }
            3 if rest.len() >= 4 => {
                let from = u32::from_le_bytes(rest[..4].try_into().ok()?);
                Some(Self::SnapshotResponse { from, data: raw.slice(5..) })
            }
            4 if rest.len() == 12 => {
                let from = u32::from_le_bytes(rest[..4].try_into().ok()?);
                let applied = u64::from_le_bytes(rest[4..12].try_into().ok()?);
                Some(Self::LearnerProgress { from, applied })
            }
            _ => None,
        }
    }
}

pub(crate) async fn wait_shutdown(shutdown: &mut watch::Receiver<bool>) {
    let _ = shutdown.wait_for(|v| *v).await;
}

pub(crate) async fn sleep_or_shutdown(shutdown: &mut watch::Receiver<bool>, dur: Duration) -> bool {
    tokio::select! {
        biased;
        () = wait_shutdown(shutdown) => true,
        () = tokio::time::sleep(dur) => false,
    }
}

pub(crate) enum OutboundConn<S> {
    Plain(S),
    Tls(Box<ClientTlsStream<S>>),
}

impl<S: AsyncRead + AsyncWrite + Unpin> OutboundConn<S> {
    pub(crate) async fn connect<F, Fut>(
        addr: SocketAddr,
        tls: Option<&PeerTlsState>,
        dial: &F,
    ) -> std::io::Result<Self>
    where
        F: Fn() -> Fut,
        Fut: Future<Output = std::io::Result<S>>,
    {
        let stream = tokio::time::timeout(Duration::from_secs(2), dial())
            .await
            .map_err(|_| std::io::Error::new(std::io::ErrorKind::TimedOut, "connect timeout"))??;
        if let Some(tls_state) = tls {
            let server_name = tls_state.server_name_for(addr);
            let tls_stream = tokio::time::timeout(
                Duration::from_secs(5),
                tls_state.connector.connect(server_name, stream),
            )
            .await
            .map_err(|_| std::io::Error::new(std::io::ErrorKind::TimedOut, "TLS timeout"))??;
            Ok(Self::Tls(Box::new(tls_stream)))
        } else {
            Ok(Self::Plain(stream))
        }
    }

    async fn flush_timed(&mut self, stall_timeout: Duration) -> std::io::Result<()> {
        tokio::time::timeout(stall_timeout, async {
            match self {
                Self::Plain(s) => s.flush().await,
                Self::Tls(s) => s.flush().await,
            }
        })
        .await
        .map_err(|_| std::io::Error::new(std::io::ErrorKind::TimedOut, "peer flush timeout"))?
    }

    async fn write_all_stream(
        &mut self,
        buf: &[u8],
        stall_timeout: Duration,
    ) -> std::io::Result<()> {
        match self {
            Self::Plain(stream) => write_all_timed(stream, buf, stall_timeout).await,
            Self::Tls(stream) => write_all_timed(&mut **stream, buf, stall_timeout).await,
        }
    }

    pub(crate) async fn write_batch_timed(
        &mut self,
        frames: &[WireFrame],
        tls_scratch: &mut Vec<u8>,
        stall_timeout: Duration,
    ) -> std::io::Result<()> {
        match self {
            Self::Plain(stream) => {
                write_all_vectored_timed(stream, frames, stall_timeout).await?;
            }
            Self::Tls(stream) => {
                tls_scratch.clear();
                let total: usize = frames.iter().map(WireFrame::total_len).sum();
                tls_scratch.reserve(total);
                for f in frames {
                    tls_scratch.extend_from_slice(f.header());
                    tls_scratch.extend_from_slice(&f.head);
                    tls_scratch.extend_from_slice(&f.tail);
                }
                write_all_timed(&mut **stream, tls_scratch, stall_timeout).await?;
                if tls_scratch.capacity() > (4 << 20) {
                    tls_scratch.clear();
                    tls_scratch.shrink_to(64 << 10);
                }
            }
        }
        self.flush_timed(stall_timeout).await
    }

    pub(crate) async fn write_snapshot_paced(
        &mut self,
        frame: &WireFrame,
        stall_timeout: Duration,
        shutdown: &mut watch::Receiver<bool>,
    ) -> std::io::Result<bool> {
        let mut hdr_written = false;
        let payload = &frame.head;
        if payload.is_empty() {
            self.write_all_stream(frame.header(), stall_timeout).await?;
            self.flush_timed(stall_timeout).await?;
            return Ok(true);
        }
        for chunk in payload.chunks(SNAPSHOT_CHUNK) {
            let started = tokio::time::Instant::now();
            if !hdr_written {
                self.write_all_stream(frame.header(), stall_timeout).await?;
                hdr_written = true;
            }
            self.write_all_stream(chunk, stall_timeout).await?;
            self.flush_timed(stall_timeout).await?;
            let elapsed = started.elapsed();
            if elapsed >= Duration::from_millis(1) && sleep_or_shutdown(shutdown, elapsed).await {
                return Ok(false);
            }
        }
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(128))]

        #[test]
        fn p13_peer_frame_roundtrip_and_fuzz(
            from in any::<u32>(),
            applied in any::<u64>(),
            payload in prop::collection::vec(any::<u8>(), 0..256),
            fuzz in prop::collection::vec(any::<u8>(), 0..256),
        ) {
            let _ = PeerFrame::decode(Bytes::from(fuzz));

            let frames = vec![
                PeerFrame::Consensus(Frame::from_bytes(Bytes::from(payload.clone()))),
                PeerFrame::SnapshotRequest { from },
                PeerFrame::SnapshotResponse { from, data: Bytes::from(payload) },
                PeerFrame::LearnerProgress { from, applied },
            ];
            for frame in frames {
                let wire = frame.encode();
                let len = u32::from_le_bytes(wire[..4].try_into().unwrap()) as usize;
                prop_assert_eq!(len, wire.len() - 4);
                let decoded = PeerFrame::decode(wire.slice(4..)).expect("valid roundtrip");
                match (frame, decoded) {
                    (PeerFrame::Consensus(a), PeerFrame::Consensus(b)) => prop_assert_eq!(a, b),
                    (PeerFrame::SnapshotRequest { from: a }, PeerFrame::SnapshotRequest { from: b }) => {
                        prop_assert_eq!(a, b);
                    }
                    (
                        PeerFrame::SnapshotResponse { from: fa, data: da },
                        PeerFrame::SnapshotResponse { from: fb, data: db },
                    ) => {
                        prop_assert_eq!((fa, da), (fb, db));
                    }
                    (
                        PeerFrame::LearnerProgress { from: fa, applied: aa },
                        PeerFrame::LearnerProgress { from: fb, applied: ab },
                    ) => {
                        prop_assert_eq!((fa, aa), (fb, ab));
                    }
                    _ => prop_assert!(false, "variant mismatch"),
                }
            }
        }
    }
}
