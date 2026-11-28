//! Wire frame definitions for peer-to-peer consensus, snapshot, and learner progress traffic.

use bytes::{BufMut, Bytes, BytesMut};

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

impl PeerFrame {
    pub(crate) fn encode(&self) -> Bytes {
        match self {
            Self::Consensus(b) => encode_parts(1, None, None, b),
            Self::SnapshotRequest { from } => encode_parts(2, Some(*from), None, &[]),
            Self::SnapshotResponse { from, data } => encode_parts(3, Some(*from), None, data),
            Self::LearnerProgress { from, applied } => {
                encode_parts(4, Some(*from), Some(*applied), &[])
            }
        }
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

fn encode_parts(tag: u8, from: Option<u32>, applied: Option<u64>, payload: &[u8]) -> Bytes {
    let extra = if from.is_some() { 4 } else { 0 } + if applied.is_some() { 8 } else { 0 };
    let body_len = 1 + extra + payload.len();
    let mut buf = BytesMut::with_capacity(4 + body_len);
    buf.put_u32_le(u32::try_from(body_len).expect("frame exceeds u32::MAX"));
    buf.put_u8(tag);
    if let Some(id) = from {
        buf.put_u32_le(id);
    }
    if let Some(a) = applied {
        buf.put_u64_le(a);
    }
    buf.put_slice(payload);
    buf.freeze()
}
