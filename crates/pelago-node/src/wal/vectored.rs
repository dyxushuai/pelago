//! Cross-platform vectored `WalBackend` using `pwritev` + `fdatasync` (`sync_data`).

use std::fs::File;
use std::io::{self, IoSlice};

/// Statically dispatched persistence backend for WAL segment writes.
pub(crate) trait WalBackend {
    #[cfg(all(test, not(feature = "shuttle")))]
    fn name(&self) -> &'static str;

    fn register_segment(&mut self, _file: &File) -> io::Result<()> {
        Ok(())
    }

    fn write_batch_and_sync(
        &mut self,
        file: &File,
        offset: u64,
        slices: &[IoSlice<'_>],
    ) -> io::Result<usize>;
}

/// Cross-platform `pwritev` + `sync_data` (`fdatasync`) WAL backend.
#[derive(Debug, Default)]
pub(crate) struct VectoredWalBackend;

impl VectoredWalBackend {
    #[must_use]
    pub(crate) fn new() -> Self {
        Self
    }
}

impl WalBackend for VectoredWalBackend {
    #[cfg(all(test, not(feature = "shuttle")))]
    fn name(&self) -> &'static str {
        "vectored-sync"
    }

    fn write_batch_and_sync(
        &mut self,
        file: &File,
        offset: u64,
        slices: &[IoSlice<'_>],
    ) -> io::Result<usize> {
        let written = pwritev_all(file, offset, slices)?;
        file.sync_data()?;
        Ok(written)
    }
}

#[cfg(unix)]
fn pwritev_all(file: &File, mut offset: u64, slices: &[IoSlice<'_>]) -> io::Result<usize> {
    use std::os::fd::AsRawFd;

    const MAX_IOV: usize = 1024;
    let total: usize = slices.iter().map(|s| s.len()).sum();
    if total == 0 {
        return Ok(0);
    }

    let mut iovecs: Vec<libc::iovec> = slices
        .iter()
        .filter(|s| !s.is_empty())
        .map(|s| libc::iovec { iov_base: s.as_ptr().cast_mut().cast(), iov_len: s.len() })
        .collect();

    let fd = file.as_raw_fd();
    let mut cursor = iovecs.as_mut_slice();
    while !cursor.is_empty() {
        let chunk_len = cursor.len().min(MAX_IOV);
        let chunk = &cursor[..chunk_len];
        let off = libc::off_t::try_from(offset)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "WAL offset exceeds off_t"))?;
        // SAFETY: `fd` borrows an open `File` for this call, `chunk` contains valid pointers and
        // lengths derived from borrowed `&IoSlice`s in `slices`, and `chunk_len <= 1024`.
        let rc = unsafe { libc::pwritev(fd, chunk.as_ptr(), chunk_len as libc::c_int, off) };
        if rc < 0 {
            let err = io::Error::last_os_error();
            if err.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            return Err(err);
        }
        if rc == 0 {
            return Err(io::Error::new(io::ErrorKind::WriteZero, "pwritev wrote zero bytes"));
        }
        let mut advanced = rc as usize;
        offset += advanced as u64;
        while advanced > 0 && !cursor.is_empty() {
            if advanced >= cursor[0].iov_len {
                advanced -= cursor[0].iov_len;
                cursor = &mut cursor[1..];
            } else {
                // SAFETY: `advanced < cursor[0].iov_len`, so offsetting stays strictly within the
                // borrowed byte slice backing `cursor[0]`.
                cursor[0].iov_base =
                    unsafe { cursor[0].iov_base.cast::<u8>().add(advanced).cast() };
                cursor[0].iov_len -= advanced;
                advanced = 0;
            }
        }
    }
    Ok(total)
}

#[cfg(not(unix))]
fn pwritev_all(file: &File, offset: u64, slices: &[IoSlice<'_>]) -> io::Result<usize> {
    use std::io::{Seek, SeekFrom, Write};

    let total: usize = slices.iter().map(|s| s.len()).sum();
    let mut f = file;
    f.seek(SeekFrom::Start(offset))?;
    let mut cur = slices;
    while !cur.is_empty() {
        while cur.first().is_some_and(|s| s.is_empty()) {
            cur = &cur[1..];
        }
        if cur.is_empty() {
            break;
        }
        match f.write_vectored(cur) {
            Ok(0) => {
                return Err(io::Error::new(
                    io::ErrorKind::WriteZero,
                    "write_vectored wrote zero bytes",
                ));
            }
            Ok(n) => IoSlice::advance_slices(&mut cur, n),
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    Ok(total)
}
