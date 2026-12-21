//! What `recv` and `send` of a one-to-one socket return once they have ended, at each call.
use super::lock;
use std::net::Shutdown;
use std::sync::Mutex;
use std::sync::atomic::{AtomicI32, Ordering};

/// How the association ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum End {
    /// One side shut it down.
    ShutDown,
    /// The peer aborted it or was lost: the error number of the kernel.
    Error(i32),
}

// `recv` or `send` goes on.
const OPEN: i32 = 0;
// `recv` returns the end of the stream. No error has this number.
const END_OF_STREAM: i32 = -1;

/// `recv` and `send` end each on its own: this side can shut one of them down. The first end
/// of each counts.
#[derive(Debug, Default)]
pub(super) struct Ends {
    recv: AtomicI32,
    send: AtomicI32,
    // Held by who writes, so that one end of the association is told to both.
    writing: Mutex<()>,
}

impl Ends {
    /// What `recv` returns after the last message.
    pub(super) fn recv(&self) -> Option<std::io::Result<()>> {
        match self.recv.load(Ordering::Acquire) {
            OPEN => None,
            END_OF_STREAM => Some(Ok(())),
            error => Some(Err(std::io::Error::from_raw_os_error(error))),
        }
    }

    /// What `send` returns.
    pub(super) fn send(&self) -> Option<std::io::Error> {
        match self.send.load(Ordering::Acquire) {
            OPEN => None,
            error => Some(std::io::Error::from_raw_os_error(error)),
        }
    }

    /// The association has ended. Whether `recv` ends with it.
    pub(super) fn set(&self, end: End) -> bool {
        let (recv, send) = match end {
            End::ShutDown => (END_OF_STREAM, libc::EPIPE),
            End::Error(error) => (error, error),
        };
        let _writing = lock(&self.writing);
        set_if_open(&self.send, send);
        set_if_open(&self.recv, recv)
    }

    /// This side shuts the socket down.
    pub(super) fn shut_down(&self, how: Shutdown) {
        let _writing = lock(&self.writing);
        if how != Shutdown::Write {
            set_if_open(&self.recv, END_OF_STREAM);
        }
        if how != Shutdown::Read {
            set_if_open(&self.send, libc::EPIPE);
        }
    }
}

fn set_if_open(slot: &AtomicI32, end: i32) -> bool {
    slot.compare_exchange(OPEN, end, Ordering::AcqRel, Ordering::Acquire)
        .is_ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn recv(ends: &Ends) -> Option<Option<i32>> {
        ends.recv()
            .map(|end| end.err().and_then(|error| error.raw_os_error()))
    }

    fn send(ends: &Ends) -> Option<i32> {
        ends.send().and_then(|error| error.raw_os_error())
    }

    /// The first end of `recv` and of `send` counts, whichever comes later.
    #[test]
    fn the_first_end_counts() {
        let ends = Ends::default();
        assert_eq!((recv(&ends), send(&ends)), (None, None));
        assert!(ends.set(End::Error(libc::ECONNRESET)));
        assert!(!ends.set(End::ShutDown));
        ends.shut_down(Shutdown::Both);
        let reset = libc::ECONNRESET;
        assert_eq!((recv(&ends), send(&ends)), (Some(Some(reset)), Some(reset)));

        let ends = Ends::default();
        assert!(ends.set(End::ShutDown));
        assert!(!ends.set(End::Error(reset)));
        assert_eq!((recv(&ends), send(&ends)), (Some(None), Some(libc::EPIPE)));
    }

    /// Each half that this side shuts down says so whatever becomes of the association, which
    /// ends the other.
    #[test]
    fn a_half_that_was_shut_down_does_not_change() {
        let timeout = libc::ETIMEDOUT;
        for (how, ended_recv, ended_send) in [
            (Shutdown::Read, Some(None), Some(timeout)),
            (Shutdown::Write, Some(Some(timeout)), Some(libc::EPIPE)),
            (Shutdown::Both, Some(None), Some(libc::EPIPE)),
        ] {
            let ends = Ends::default();
            ends.shut_down(how);
            assert_eq!(recv(&ends).is_some(), how != Shutdown::Write);
            assert_eq!(send(&ends).is_some(), how != Shutdown::Read);
            assert_eq!(ends.set(End::Error(timeout)), how == Shutdown::Write);
            assert_eq!((recv(&ends), send(&ends)), (ended_recv, ended_send));
        }
    }
}
