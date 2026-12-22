//! What `recv` and `send` of a one-to-one socket return once they have ended, at each call.
use crate::{AssocChangeState, Notification};
use std::net::Shutdown;
use std::sync::atomic::{AtomicI32, Ordering};

/// How the association ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum End {
    /// One side shut it down.
    ShutDown,
    /// The peer aborted it or was lost: the error number of the kernel.
    Error(i32),
}

impl End {
    /// The end that a call has learned of which failed with `error`. Another error says
    /// nothing of the association.
    pub(super) fn of_error(error: i32) -> Option<Self> {
        matches!(
            error,
            libc::ECONNRESET | libc::ETIMEDOUT | libc::ECONNABORTED | libc::ECONNREFUSED
        )
        .then_some(Self::Error(error))
    }

    /// The end that `notification` tells. When the peer aborted, `info` has the causes. When Linux
    /// aborted, because the peer broke the protocol, there is a `cause` alone. Without either, the
    /// association is taken as lost.
    pub(super) fn of_notification(notification: &Notification) -> Option<Self> {
        let Notification::AssociationChange(change) = notification else {
            return None;
        };
        match change.state {
            AssocChangeState::ShutdownComplete => Some(Self::ShutDown),
            AssocChangeState::CommLost => Some(Self::Error(if !change.info.is_empty() {
                libc::ECONNRESET
            } else if change.cause != 0 {
                libc::ECONNABORTED
            } else {
                libc::ETIMEDOUT
            })),
            _ => None,
        }
    }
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
    // How the association has ended, whatever this side has shut down before. An abort or the
    // loss of the peer counts after a shutdown too, which may not have been complete.
    association: AtomicI32,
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

    /// Whether a call has learned of the end of the association.
    pub(super) fn association_has_ended(&self) -> bool {
        self.association.load(Ordering::Acquire) != OPEN
    }

    /// The error of an association that has not been shut down in order.
    pub(super) fn association_error(&self) -> Option<std::io::Error> {
        match self.association.load(Ordering::Acquire) {
            OPEN | END_OF_STREAM => None,
            error => Some(std::io::Error::from_raw_os_error(error)),
        }
    }

    /// The association has ended. Whether `recv` ends with it.
    pub(super) fn set(&self, end: End) -> bool {
        let (recv, send) = match end {
            End::ShutDown => (END_OF_STREAM, libc::EPIPE),
            End::Error(error) => (error, error),
        };
        replace(&self.send, OPEN, send);
        let ended = replace(&self.recv, OPEN, recv);
        if !replace(&self.association, OPEN, recv) {
            replace(&self.association, END_OF_STREAM, recv);
        }
        ended
    }

    /// This side shuts the socket down.
    pub(super) fn shut_down(&self, how: Shutdown) {
        if how != Shutdown::Write {
            replace(&self.recv, OPEN, END_OF_STREAM);
        }
        if how != Shutdown::Read {
            replace(&self.send, OPEN, libc::EPIPE);
        }
    }
}

// Whether `slot` had `old`, and has `new` now.
fn replace(slot: &AtomicI32, old: i32, new: i32) -> bool {
    slot.compare_exchange(old, new, Ordering::AcqRel, Ordering::Acquire)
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
        assert!(!ends.association_has_ended());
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

    /// An association that is aborted while it shuts down was not shut down in order.
    #[test]
    fn an_error_of_the_association_counts_after_a_shutdown() {
        let error = |ends: &Ends| {
            let error = ends.association_error();
            error.and_then(|error| error.raw_os_error())
        };
        let (reset, timeout) = (libc::ECONNRESET, libc::ETIMEDOUT);
        let ends = Ends::default();
        ends.set(End::ShutDown);
        assert_eq!((ends.association_has_ended(), error(&ends)), (true, None));
        for end in [End::Error(reset), End::ShutDown, End::Error(timeout)] {
            ends.set(end);
            assert_eq!(error(&ends), Some(reset));
        }
    }

    /// Linux puts the causes of the peer's abort in the notification of it, and says of its own
    /// abort the cause alone.
    #[test]
    fn the_notification_of_an_abort_has_its_causes() {
        let change = |state, cause, info: &[u8]| {
            Notification::AssociationChange(crate::AssociationChange {
                state,
                cause,
                outbound_streams: 0,
                inbound_streams: 0,
                assoc_id: 0,
                info: info.to_vec(),
            })
        };
        let lost = AssocChangeState::CommLost;
        let (reset, aborted) = (libc::ECONNRESET, libc::ECONNABORTED);
        for (state, cause, info, end) in [
            (lost, 12, &[0, 12, 0, 4][..], Some(End::Error(reset))),
            (lost, 13, &[], Some(End::Error(aborted))),
            (lost, 0, &[], Some(End::Error(libc::ETIMEDOUT))),
            (
                AssocChangeState::ShutdownComplete,
                0,
                &[],
                Some(End::ShutDown),
            ),
            (AssocChangeState::CommUp, 0, &[], None),
        ] {
            assert_eq!(End::of_notification(&change(state, cause, info)), end);
        }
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
            assert!(!ends.association_has_ended());
            assert_eq!(ends.set(End::Error(timeout)), how == Shutdown::Write);
            assert!(ends.association_has_ended());
            assert_eq!((recv(&ends), send(&ends)), (ended_recv, ended_send));
        }
    }
}
