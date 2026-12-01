//! Wire frame definitions for peer-to-peer consensus, snapshot, and learner progress traffic.

use std::io::IoSlice;

use bytes::Bytes;
#[cfg(test)]
use bytes::BytesMut;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;

/// Wire frame exchanged between pelago peer nodes over TCP (or TLS).
#[derive(Clone, Debug)]
pub(crate) enum PeerFrame {
    /// QuePaxa consensus protocol message.
    Consensus(Bytes),
    /// Request the peer's latest node snapshot (`from` is the requester's node ID).
    SnapshotRequest { from: u32 },
    /// Response carrying an encoded node snapshot (`from` is the sender's node ID).
    SnapshotResponse { from: u32, data: Bytes },
    /// Periodic catch-up progress report from a non-voting learner/observer.
    LearnerProgress { from: u32, applied: u64 },
}

/// Stack-framed peer wire message holding an inline `[len][tag][meta]` header plus a zero-copy
/// `Bytes` payload for vectored (`IoSlice`) writes without copying payload bytes.
#[derive(Clone, Debug)]
pub(crate) struct WireFrame {
    hdr: [u8; 17],
    hdr_len: u8,
    pub(crate) payload: Bytes,
}

impl WireFrame {
    #[inline]
    pub(crate) fn header(&self) -> &[u8] {
        &self.hdr[..self.hdr_len as usize]
    }

    #[inline]
    pub(crate) fn total_len(&self) -> usize {
        self.hdr_len as usize + self.payload.len()
    }

    #[inline]
    pub(crate) fn body_len(&self) -> usize {
        (self.hdr_len as usize - 4) + self.payload.len()
    }

    fn build(tag: u8, from: Option<u32>, applied: Option<u64>, payload: Bytes) -> Self {
        let extra = if from.is_some() { 4 } else { 0 } + if applied.is_some() { 8 } else { 0 };
        let body_len = 1 + extra + payload.len();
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
        Self { hdr, hdr_len: pos as u8, payload }
    }
}

pub(crate) async fn write_all_vectored(
    stream: &mut TcpStream,
    frames: &[WireFrame],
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
            let hdr = f.header();
            if cur_off < hdr.len() {
                slices[count] = IoSlice::new(&hdr[cur_off..]);
                count += 1;
                if count < MAX_IOV && !f.payload.is_empty() {
                    slices[count] = IoSlice::new(&f.payload);
                    count += 1;
                }
            } else {
                let p_off = cur_off - hdr.len();
                if p_off < f.payload.len() {
                    slices[count] = IoSlice::new(&f.payload[p_off..]);
                    count += 1;
                }
            }
            cur_idx += 1;
            cur_off = 0;
        }
        if count == 0 {
            idx += 1;
            offset = 0;
            continue;
        }
        let n = stream.write_vectored(&slices[..count]).await?;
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

impl PeerFrame {
    pub(crate) fn into_wire(self) -> WireFrame {
        match self {
            Self::Consensus(b) => WireFrame::build(1, None, None, b),
            Self::SnapshotRequest { from } => WireFrame::build(2, Some(from), None, Bytes::new()),
            Self::SnapshotResponse { from, data } => WireFrame::build(3, Some(from), None, data),
            Self::LearnerProgress { from, applied } => {
                WireFrame::build(4, Some(from), Some(applied), Bytes::new())
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn encode(&self) -> Bytes {
        let wf = self.clone().into_wire();
        let mut buf = BytesMut::with_capacity(wf.total_len());
        buf.extend_from_slice(wf.header());
        buf.extend_from_slice(&wf.payload);
        buf.freeze()
    }

    pub(crate) fn decode(raw: Bytes) -> Option<Self> {
        let (&tag, rest) = raw.split_first()?;
        match tag {
            1 => Some(Self::Consensus(raw.slice(1..))),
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
                PeerFrame::Consensus(Bytes::from(payload.clone())),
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
