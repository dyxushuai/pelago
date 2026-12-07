//! Linux `io_uring` WAL backend (`WriteFixed` + `IOSQE_IO_LINK` -> `Fsync(DATASYNC)`) with
//! automatic fallback to [`VectoredWalBackend`] on `EPERM` / `ENOSYS` / `EOPNOTSUPP`.

use std::fs::File;
use std::io::{self, IoSlice};

use super::vectored::{VectoredWalBackend, WalBackend};

#[derive(Debug)]
pub(crate) enum AutoWalBackend {
    Vectored(VectoredWalBackend),
    #[cfg(all(target_os = "linux", feature = "io-uring"))]
    IoUring(Box<IoUringWalBackend>),
}

impl AutoWalBackend {
    #[must_use]
    pub(crate) fn open(prefer_uring: bool) -> Self {
        Self::open_with_probe_error(prefer_uring, None)
    }

    #[must_use]
    pub(crate) fn open_with_probe_error(prefer_uring: bool, injected_errno: Option<i32>) -> Self {
        if !prefer_uring {
            return Self::Vectored(VectoredWalBackend::new());
        }
        #[cfg(all(target_os = "linux", feature = "io-uring"))]
        {
            match IoUringWalBackend::new_with_probe_error(injected_errno) {
                Ok(uring) => Self::IoUring(Box::new(uring)),
                Err(e) => {
                    if is_uring_unavailable(&e) {
                        tracing::warn!(
                            "io_uring WAL unavailable ({e}); falling back to vectored pwritev + fdatasync"
                        );
                    } else {
                        tracing::warn!(
                            "io_uring WAL setup failed ({e}); falling back to vectored pwritev + fdatasync"
                        );
                    }
                    Self::Vectored(VectoredWalBackend::new())
                }
            }
        }
        #[cfg(not(all(target_os = "linux", feature = "io-uring")))]
        {
            let _ = injected_errno;
            Self::Vectored(VectoredWalBackend::new())
        }
    }

    #[cfg(all(test, not(feature = "shuttle")))]
    #[must_use]
    pub(crate) fn is_io_uring(&self) -> bool {
        #[cfg(all(target_os = "linux", feature = "io-uring"))]
        {
            matches!(self, Self::IoUring(_))
        }
        #[cfg(not(all(target_os = "linux", feature = "io-uring")))]
        {
            false
        }
    }
}

impl WalBackend for AutoWalBackend {
    #[cfg(all(test, not(feature = "shuttle")))]
    fn name(&self) -> &'static str {
        match self {
            Self::Vectored(b) => b.name(),
            #[cfg(all(target_os = "linux", feature = "io-uring"))]
            Self::IoUring(b) => b.name(),
        }
    }

    fn register_segment(&mut self, file: &File) -> io::Result<()> {
        match self {
            Self::Vectored(b) => b.register_segment(file),
            #[cfg(all(target_os = "linux", feature = "io-uring"))]
            Self::IoUring(b) => b.register_segment(file),
        }
    }

    fn write_batch_and_sync(
        &mut self,
        file: &File,
        offset: u64,
        slices: &[IoSlice<'_>],
    ) -> io::Result<usize> {
        match self {
            Self::Vectored(b) => b.write_batch_and_sync(file, offset, slices),
            #[cfg(all(target_os = "linux", feature = "io-uring"))]
            Self::IoUring(b) => b.write_batch_and_sync(file, offset, slices),
        }
    }
}

#[cfg(all(target_os = "linux", feature = "io-uring"))]
fn is_uring_unavailable(err: &io::Error) -> bool {
    matches!(
        err.raw_os_error(),
        Some(code) if code == libc::EPERM || code == libc::ENOSYS || code == libc::EOPNOTSUPP
    )
}

#[cfg(all(target_os = "linux", feature = "io-uring"))]
mod linux_impl {
    use std::fmt;
    use std::fs::File;
    use std::io::{self, IoSlice};
    use std::os::fd::AsRawFd;

    use io_uring::{IoUring, Probe, opcode, squeue, types};

    use super::super::vectored::WalBackend;

    const SQ_DEPTH: u32 = 32;
    const POOL_SLOTS: usize = 8;
    const BUF_SIZE: usize = 128 * 1024;

    pub(crate) struct IoUringWalBackend {
        // Declared before `buffers` so Drop runs unregister before buffer deallocation.
        ring: IoUring,
        buffers: Vec<Box<[u8]>>,
        has_registered_fd: bool,
        poisoned: bool,
    }

    impl fmt::Debug for IoUringWalBackend {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.debug_struct("IoUringWalBackend")
                .field("slots", &POOL_SLOTS)
                .field("slot_bytes", &BUF_SIZE)
                .field("has_registered_fd", &self.has_registered_fd)
                .field("poisoned", &self.poisoned)
                .finish_non_exhaustive()
        }
    }

    impl Drop for IoUringWalBackend {
        fn drop(&mut self) {
            if self.has_registered_fd {
                let _ = self.ring.submitter().unregister_files();
            }
            let _ = self.ring.submitter().unregister_buffers();
        }
    }

    impl IoUringWalBackend {
        pub(crate) fn new_with_probe_error(injected_errno: Option<i32>) -> io::Result<Self> {
            if let Some(errno) = injected_errno {
                return Err(io::Error::from_raw_os_error(errno));
            }
            let ring = IoUring::new(SQ_DEPTH)?;
            let mut probe = Probe::new();
            ring.submitter().register_probe(&mut probe)?;
            if !probe.is_supported(opcode::WriteFixed::CODE)
                || !probe.is_supported(opcode::Fsync::CODE)
            {
                return Err(io::Error::from_raw_os_error(libc::ENOSYS));
            }

            let mut buffers: Vec<Box<[u8]>> =
                (0..POOL_SLOTS).map(|_| vec![0u8; BUF_SIZE].into_boxed_slice()).collect();
            let iovecs: Vec<libc::iovec> = buffers
                .iter_mut()
                .map(|b| libc::iovec { iov_base: b.as_mut_ptr().cast(), iov_len: b.len() })
                .collect();
            // SAFETY: Each `Box<[u8]>` in `buffers` has a stable heap address for the lifetime of
            // `Self` (dropped after `self.ring`), and `Drop` unregisters the buffers first.
            unsafe { ring.submitter().register_buffers(&iovecs)? };

            Ok(Self { ring, buffers, has_registered_fd: false, poisoned: false })
        }

        fn submit_chunk(
            &mut self,
            offset: u64,
            filled: &[usize],
            with_fsync: bool,
        ) -> io::Result<()> {
            let sqe_count = filled.len() + usize::from(with_fsync);
            let mut cur_off = offset;
            let mut sq = self.ring.submission();
            if sq.capacity().saturating_sub(sq.len()) < sqe_count {
                return Err(io::Error::other("io_uring submission queue full"));
            }
            for (idx, &len) in filled.iter().enumerate() {
                let is_last_write = idx + 1 == filled.len();
                let mut entry = opcode::WriteFixed::new(
                    types::Fixed(0),
                    self.buffers[idx].as_ptr(),
                    u32::try_from(len).map_err(|_| {
                        io::Error::new(io::ErrorKind::InvalidInput, "WriteFixed chunk exceeds u32")
                    })?,
                    idx as u16,
                )
                .offset(cur_off)
                .build()
                .user_data(idx as u64 + 1);
                if !is_last_write || with_fsync {
                    entry = entry.flags(squeue::Flags::IO_LINK);
                }
                // SAFETY: `self.buffers[idx]` is a registered fixed buffer remaining immutable and
                // live until all `sqe_count` CQEs are reaped below.
                unsafe {
                    sq.push(&entry)
                        .map_err(|_| io::Error::other("io_uring submission queue full"))?;
                }
                cur_off += len as u64;
            }
            if with_fsync {
                let fsync = opcode::Fsync::new(types::Fixed(0))
                    .flags(types::FsyncFlags::DATASYNC)
                    .build()
                    .user_data(u64::MAX);
                // SAFETY: `Fsync` references registered `Fixed(0)` whose `File` stays open and
                // borrowed until `submit_and_wait(sqe_count)` completes.
                unsafe {
                    sq.push(&fsync)
                        .map_err(|_| io::Error::other("io_uring submission queue full"))?;
                }
            }
            drop(sq);

            self.ring.submit_and_wait(sqe_count).inspect_err(|_| self.poisoned = true)?;
            let mut cq = self.ring.completion();
            let mut reaped = 0usize;
            let mut write_results = vec![0usize; filled.len()];
            let mut first_err: Option<io::Error> = None;

            for cqe in &mut cq {
                reaped += 1;
                let res = cqe.result();
                if res < 0 {
                    if first_err.is_none() {
                        first_err = Some(io::Error::from_raw_os_error(-res));
                    }
                    continue;
                }
                let tag = cqe.user_data();
                if tag != u64::MAX {
                    let idx = (tag - 1) as usize;
                    if idx < write_results.len() {
                        write_results[idx] = res as usize;
                    }
                }
            }
            if reaped != sqe_count {
                self.poisoned = true;
                return Err(io::Error::other("io_uring CQE count mismatch"));
            }
            if let Some(err) = first_err {
                return Err(err);
            }
            for (got, &expected) in write_results.iter().zip(filled.iter()) {
                if *got != expected {
                    return Err(io::Error::new(
                        io::ErrorKind::WriteZero,
                        format!("io_uring short WriteFixed: wrote {got} of {expected} bytes"),
                    ));
                }
            }
            Ok(())
        }
    }

    impl WalBackend for IoUringWalBackend {
        #[cfg(all(test, not(feature = "shuttle")))]
        fn name(&self) -> &'static str {
            "io-uring"
        }

        fn register_segment(&mut self, file: &File) -> io::Result<()> {
            if self.poisoned {
                return Err(io::Error::other("io_uring WAL backend is poisoned"));
            }
            let fds = [file.as_raw_fd()];
            if self.has_registered_fd {
                self.ring.submitter().register_files_update(0, &fds)?;
            } else {
                self.ring.submitter().register_files(&fds)?;
                self.has_registered_fd = true;
            }
            Ok(())
        }

        fn write_batch_and_sync(
            &mut self,
            file: &File,
            offset: u64,
            slices: &[IoSlice<'_>],
        ) -> io::Result<usize> {
            if self.poisoned {
                return Err(io::Error::other("io_uring WAL backend is poisoned"));
            }
            if !self.has_registered_fd {
                self.register_segment(file)?;
            }
            let total: usize = slices.iter().map(|s| s.len()).sum();
            if total == 0 {
                return Ok(0);
            }

            let mut slice_idx = 0usize;
            let mut slice_off = 0usize;
            let mut written_total = 0usize;

            while slice_idx < slices.len() {
                let mut filled = Vec::with_capacity(POOL_SLOTS);
                let mut slot_idx = 0usize;
                let mut slot_pos = 0usize;

                while slice_idx < slices.len() {
                    let src = &slices[slice_idx][slice_off..];
                    if src.is_empty() {
                        slice_idx += 1;
                        slice_off = 0;
                        continue;
                    }
                    let take = src.len().min(BUF_SIZE - slot_pos);
                    self.buffers[slot_idx][slot_pos..slot_pos + take].copy_from_slice(&src[..take]);
                    slot_pos += take;
                    slice_off += take;
                    if slice_off == slices[slice_idx].len() {
                        slice_idx += 1;
                        slice_off = 0;
                    }
                    if slot_pos == BUF_SIZE {
                        filled.push(slot_pos);
                        slot_idx += 1;
                        slot_pos = 0;
                        if slot_idx == POOL_SLOTS {
                            break;
                        }
                    }
                }
                if slot_pos > 0 {
                    filled.push(slot_pos);
                }
                while slice_idx < slices.len() && slice_off == 0 && slices[slice_idx].is_empty() {
                    slice_idx += 1;
                }
                if filled.is_empty() {
                    continue;
                }
                let is_final = slice_idx == slices.len();
                let chunk_bytes: usize = filled.iter().sum();
                self.submit_chunk(offset + written_total as u64, &filled, is_final)?;
                written_total += chunk_bytes;
            }

            Ok(total)
        }
    }
}

#[cfg(all(target_os = "linux", feature = "io-uring"))]
pub(crate) use linux_impl::IoUringWalBackend;
