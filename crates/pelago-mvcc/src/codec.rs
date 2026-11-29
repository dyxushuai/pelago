//! Deterministic binary codec for [`Command`].

use bytes::{BufMut, Bytes, BytesMut};

use crate::command::{
    Command, CompactReq, Compare, CompareOp, CompareTarget, DeleteRangeReq, MemberMeta, PutReq,
    RangeReq, SortOrder, SortTarget, TxnOp, TxnReq,
};
use crate::types::Error;

const WIRE_VERSION: u8 = 1;
const MAX_DECODE_DEPTH: usize = 16;

pub(crate) fn encode_command(cmd: &Command) -> Bytes {
    let mut buf = BytesMut::with_capacity(64);
    buf.put_u8(WIRE_VERSION);
    match cmd {
        Command::Put(p) => {
            buf.put_u8(1);
            put_put(&mut buf, p);
        }
        Command::DeleteRange(d) => {
            buf.put_u8(2);
            put_delete(&mut buf, d);
        }
        Command::Txn(t) => {
            buf.put_u8(3);
            put_txn(&mut buf, t);
        }
        Command::Compact(c) => {
            buf.put_u8(4);
            buf.put_i64_le(c.revision);
        }
        Command::LeaseGrant { id, ttl_secs } => {
            buf.put_u8(5);
            buf.put_i64_le(*id);
            buf.put_i64_le(*ttl_secs);
        }
        Command::LeaseRevoke { id } => {
            buf.put_u8(6);
            buf.put_i64_le(*id);
        }
        Command::LeaseKeepAlive { id } => {
            buf.put_u8(7);
            buf.put_i64_le(*id);
        }
        Command::LeaseExpire { id, expected_epoch } => {
            buf.put_u8(8);
            buf.put_i64_le(*id);
            buf.put_u64_le(*expected_epoch);
        }
        Command::AlarmActivate { member_id, alarm } => {
            buf.put_u8(9);
            buf.put_u64_le(*member_id);
            buf.put_u8(*alarm);
        }
        Command::AlarmDeactivate { member_id, alarm } => {
            buf.put_u8(10);
            buf.put_u64_le(*member_id);
            buf.put_u8(*alarm);
        }
        Command::MemberMetaUpsert { id, meta } => {
            buf.put_u8(11);
            buf.put_u32_le(*id);
            put_str(&mut buf, &meta.name);
            put_str_vec(&mut buf, &meta.peer_urls);
            put_str_vec(&mut buf, &meta.client_urls);
            put_bool(&mut buf, meta.is_learner);
        }
        Command::MemberMetaRemove { id } => {
            buf.put_u8(12);
            buf.put_u32_le(*id);
        }
        Command::MemberAdd { min_id, meta } => {
            buf.put_u8(13);
            buf.put_u32_le(*min_id);
            put_str(&mut buf, &meta.name);
            put_str_vec(&mut buf, &meta.peer_urls);
            put_str_vec(&mut buf, &meta.client_urls);
            put_bool(&mut buf, meta.is_learner);
        }
    }
    buf.freeze()
}

pub(crate) fn decode_command(input: &[u8]) -> Result<Command, Error> {
    let mut r = Reader::new(input);
    let ver = r.u8()?;
    if ver != WIRE_VERSION {
        return Err(Error::InvalidCommand("unsupported command wire version"));
    }
    let tag = r.u8()?;
    let cmd = match tag {
        1 => Command::Put(get_put(&mut r)?),
        2 => Command::DeleteRange(get_delete(&mut r)?),
        3 => Command::Txn(get_txn(&mut r, 0)?),
        4 => Command::Compact(CompactReq { revision: r.i64()? }),
        5 => Command::LeaseGrant { id: r.i64()?, ttl_secs: r.i64()? },
        6 => Command::LeaseRevoke { id: r.i64()? },
        7 => Command::LeaseKeepAlive { id: r.i64()? },
        8 => Command::LeaseExpire { id: r.i64()?, expected_epoch: r.u64()? },
        9 => Command::AlarmActivate { member_id: r.u64()?, alarm: r.u8()? },
        10 => Command::AlarmDeactivate { member_id: r.u64()?, alarm: r.u8()? },
        11 => Command::MemberMetaUpsert {
            id: r.u32()?,
            meta: MemberMeta {
                name: r.str()?,
                peer_urls: r.str_vec()?,
                client_urls: r.str_vec()?,
                is_learner: r.bool()?,
            },
        },
        12 => Command::MemberMetaRemove { id: r.u32()? },
        13 => Command::MemberAdd {
            min_id: r.u32()?,
            meta: MemberMeta {
                name: r.str()?,
                peer_urls: r.str_vec()?,
                client_urls: r.str_vec()?,
                is_learner: r.bool()?,
            },
        },
        _ => return Err(Error::InvalidCommand("unknown command tag")),
    };
    if !r.is_empty() {
        return Err(Error::InvalidCommand("trailing bytes in command"));
    }
    Ok(cmd)
}

fn put_bytes(buf: &mut BytesMut, b: &[u8]) {
    buf.put_u32_le(u32::try_from(b.len()).expect("command slice exceeds u32::MAX"));
    buf.put_slice(b);
}

fn put_str(buf: &mut BytesMut, s: &str) {
    put_bytes(buf, s.as_bytes());
}

fn put_str_vec(buf: &mut BytesMut, items: &[String]) {
    buf.put_u32_le(u32::try_from(items.len()).expect("command list exceeds u32::MAX"));
    for item in items {
        put_str(buf, item);
    }
}

fn put_bool(buf: &mut BytesMut, v: bool) {
    buf.put_u8(u8::from(v));
}

fn put_range(buf: &mut BytesMut, r: &RangeReq) {
    put_bytes(buf, &r.key);
    put_bytes(buf, &r.range_end);
    buf.put_i64_le(r.limit);
    buf.put_i64_le(r.revision);
    buf.put_u8(match r.sort_order {
        SortOrder::None => 0,
        SortOrder::Ascend => 1,
        SortOrder::Descend => 2,
    });
    buf.put_u8(match r.sort_target {
        SortTarget::Key => 0,
        SortTarget::Version => 1,
        SortTarget::Create => 2,
        SortTarget::Mod => 3,
        SortTarget::Value => 4,
    });
    put_bool(buf, r.keys_only);
    put_bool(buf, r.count_only);
    buf.put_i64_le(r.min_mod_revision);
    buf.put_i64_le(r.max_mod_revision);
    buf.put_i64_le(r.min_create_revision);
    buf.put_i64_le(r.max_create_revision);
}

fn put_put(buf: &mut BytesMut, p: &PutReq) {
    put_bytes(buf, &p.key);
    put_bytes(buf, &p.value);
    buf.put_i64_le(p.lease);
    put_bool(buf, p.prev_kv);
    put_bool(buf, p.ignore_value);
    put_bool(buf, p.ignore_lease);
}

fn put_delete(buf: &mut BytesMut, d: &DeleteRangeReq) {
    put_bytes(buf, &d.key);
    put_bytes(buf, &d.range_end);
    put_bool(buf, d.prev_kv);
}

fn put_compare(buf: &mut BytesMut, c: &Compare) {
    buf.put_u8(match c.op {
        CompareOp::Equal => 0,
        CompareOp::Greater => 1,
        CompareOp::Less => 2,
        CompareOp::NotEqual => 3,
    });
    put_bytes(buf, &c.key);
    put_bytes(buf, &c.range_end);
    match &c.target {
        CompareTarget::Version(v) => {
            buf.put_u8(0);
            buf.put_i64_le(*v);
        }
        CompareTarget::CreateRevision(v) => {
            buf.put_u8(1);
            buf.put_i64_le(*v);
        }
        CompareTarget::ModRevision(v) => {
            buf.put_u8(2);
            buf.put_i64_le(*v);
        }
        CompareTarget::Value(v) => {
            buf.put_u8(3);
            put_bytes(buf, v);
        }
        CompareTarget::Lease(v) => {
            buf.put_u8(4);
            buf.put_i64_le(*v);
        }
    }
}

fn put_txn_op(buf: &mut BytesMut, op: &TxnOp) {
    match op {
        TxnOp::Range(r) => {
            buf.put_u8(0);
            put_range(buf, r);
        }
        TxnOp::Put(p) => {
            buf.put_u8(1);
            put_put(buf, p);
        }
        TxnOp::DeleteRange(d) => {
            buf.put_u8(2);
            put_delete(buf, d);
        }
        TxnOp::Txn(t) => {
            buf.put_u8(3);
            put_txn(buf, t);
        }
    }
}

fn put_txn(buf: &mut BytesMut, t: &TxnReq) {
    buf.put_u32_le(u32::try_from(t.compare.len()).expect("too many compares"));
    for c in &t.compare {
        put_compare(buf, c);
    }
    buf.put_u32_le(u32::try_from(t.success.len()).expect("too many success ops"));
    for op in &t.success {
        put_txn_op(buf, op);
    }
    buf.put_u32_le(u32::try_from(t.failure.len()).expect("too many failure ops"));
    for op in &t.failure {
        put_txn_op(buf, op);
    }
}

pub(crate) struct Reader<'a> {
    buf: &'a [u8],
}

impl<'a> Reader<'a> {
    pub(crate) fn new(buf: &'a [u8]) -> Self {
        Self { buf }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.buf.is_empty()
    }

    fn take(&mut self, n: usize) -> Result<&'a [u8], Error> {
        if self.buf.len() < n {
            return Err(Error::InvalidCommand("unexpected EOF"));
        }
        let (head, tail) = self.buf.split_at(n);
        self.buf = tail;
        Ok(head)
    }

    pub(crate) fn u8(&mut self) -> Result<u8, Error> {
        Ok(self.take(1)?[0])
    }

    fn bool(&mut self) -> Result<bool, Error> {
        match self.u8()? {
            0 => Ok(false),
            1 => Ok(true),
            _ => Err(Error::InvalidCommand("invalid boolean")),
        }
    }

    pub(crate) fn u32(&mut self) -> Result<u32, Error> {
        let b: [u8; 4] = self.take(4)?.try_into().expect("slice len 4");
        Ok(u32::from_le_bytes(b))
    }

    pub(crate) fn u64(&mut self) -> Result<u64, Error> {
        let b: [u8; 8] = self.take(8)?.try_into().expect("slice len 8");
        Ok(u64::from_le_bytes(b))
    }

    pub(crate) fn i64(&mut self) -> Result<i64, Error> {
        let b: [u8; 8] = self.take(8)?.try_into().expect("slice len 8");
        Ok(i64::from_le_bytes(b))
    }

    pub(crate) fn bytes(&mut self) -> Result<Bytes, Error> {
        let len = self.u32()? as usize;
        Ok(Bytes::copy_from_slice(self.take(len)?))
    }

    pub(crate) fn str(&mut self) -> Result<String, Error> {
        let len = self.u32()? as usize;
        let slice = self.take(len)?;
        std::str::from_utf8(slice)
            .map(ToOwned::to_owned)
            .map_err(|_| Error::InvalidCommand("invalid utf-8 in command"))
    }

    pub(crate) fn str_vec(&mut self) -> Result<Vec<String>, Error> {
        let count = self.u32()? as usize;
        let mut out = Vec::with_capacity(count.min(64));
        for _ in 0..count {
            out.push(self.str()?);
        }
        Ok(out)
    }
}

fn get_range(r: &mut Reader<'_>) -> Result<RangeReq, Error> {
    let key = r.bytes()?;
    let range_end = r.bytes()?;
    let limit = r.i64()?;
    let revision = r.i64()?;
    let sort_order = match r.u8()? {
        0 => SortOrder::None,
        1 => SortOrder::Ascend,
        2 => SortOrder::Descend,
        _ => return Err(Error::InvalidCommand("invalid sort order")),
    };
    let sort_target = match r.u8()? {
        0 => SortTarget::Key,
        1 => SortTarget::Version,
        2 => SortTarget::Create,
        3 => SortTarget::Mod,
        4 => SortTarget::Value,
        _ => return Err(Error::InvalidCommand("invalid sort target")),
    };
    Ok(RangeReq {
        key,
        range_end,
        limit,
        revision,
        sort_order,
        sort_target,
        keys_only: r.bool()?,
        count_only: r.bool()?,
        min_mod_revision: r.i64()?,
        max_mod_revision: r.i64()?,
        min_create_revision: r.i64()?,
        max_create_revision: r.i64()?,
    })
}

fn get_put(r: &mut Reader<'_>) -> Result<PutReq, Error> {
    Ok(PutReq {
        key: r.bytes()?,
        value: r.bytes()?,
        lease: r.i64()?,
        prev_kv: r.bool()?,
        ignore_value: r.bool()?,
        ignore_lease: r.bool()?,
    })
}

fn get_delete(r: &mut Reader<'_>) -> Result<DeleteRangeReq, Error> {
    Ok(DeleteRangeReq { key: r.bytes()?, range_end: r.bytes()?, prev_kv: r.bool()? })
}

fn get_compare(r: &mut Reader<'_>) -> Result<Compare, Error> {
    let op = match r.u8()? {
        0 => CompareOp::Equal,
        1 => CompareOp::Greater,
        2 => CompareOp::Less,
        3 => CompareOp::NotEqual,
        _ => return Err(Error::InvalidCommand("invalid compare op")),
    };
    let key = r.bytes()?;
    let range_end = r.bytes()?;
    let target = match r.u8()? {
        0 => CompareTarget::Version(r.i64()?),
        1 => CompareTarget::CreateRevision(r.i64()?),
        2 => CompareTarget::ModRevision(r.i64()?),
        3 => CompareTarget::Value(r.bytes()?),
        4 => CompareTarget::Lease(r.i64()?),
        _ => return Err(Error::InvalidCommand("invalid compare target")),
    };
    Ok(Compare { op, key, range_end, target })
}

fn get_txn_op(r: &mut Reader<'_>, depth: usize) -> Result<TxnOp, Error> {
    match r.u8()? {
        0 => Ok(TxnOp::Range(get_range(r)?)),
        1 => Ok(TxnOp::Put(get_put(r)?)),
        2 => Ok(TxnOp::DeleteRange(get_delete(r)?)),
        3 => Ok(TxnOp::Txn(get_txn(r, depth + 1)?)),
        _ => Err(Error::InvalidCommand("invalid txn op tag")),
    }
}

fn get_txn(r: &mut Reader<'_>, depth: usize) -> Result<TxnReq, Error> {
    if depth > MAX_DECODE_DEPTH {
        return Err(Error::TxnTooDeep);
    }
    let cmp_len = r.u32()? as usize;
    let mut compare = Vec::with_capacity(cmp_len.min(64));
    for _ in 0..cmp_len {
        compare.push(get_compare(r)?);
    }
    let suc_len = r.u32()? as usize;
    let mut success = Vec::with_capacity(suc_len.min(64));
    for _ in 0..suc_len {
        success.push(get_txn_op(r, depth)?);
    }
    let fail_len = r.u32()? as usize;
    let mut failure = Vec::with_capacity(fail_len.min(64));
    for _ in 0..fail_len {
        failure.push(get_txn_op(r, depth)?);
    }
    Ok(TxnReq { compare, success, failure })
}
