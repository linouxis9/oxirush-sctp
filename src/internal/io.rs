//! The registered descriptor of a socket, and what wakes a send that waits on it.
use super::lock;
use std::os::fd::OwnedFd;
use std::pin::pin;
use std::sync::Mutex;
use std::task::{Context, Waker};
use tokio::io::unix::AsyncFd;
use tokio::sync::Notify;
use tokio::sync::futures::Notified;

#[derive(Debug)]
pub(super) struct Io {
    pub(super) fd: AsyncFd<OwnedFd>,
    // What a send that waits for room waits for beside it: a change after which the send must
    // be tried again. The kernel does not say each time that the socket is writable then.
    changed: Notify,
    // The task of the last `poll_send` that had to wait.
    polled: Mutex<Option<Waker>>,
}

impl Io {
    pub(super) fn new(fd: OwnedFd) -> std::io::Result<Self> {
        // Tokio 1.53.3 deprecates `AsyncFd::new` for a value that may close its descriptor
        // while it is registered. An `OwnedFd` keeps it open until the `AsyncFd` drops it,
        // after the registration. `AsyncFd::register`, which says so, is not in the
        // versions of Tokio before it, which the crate takes.
        #[allow(deprecated)]
        let fd = AsyncFd::new(fd)?;
        Ok(Self {
            fd,
            changed: Notify::new(),
            polled: Mutex::new(None),
        })
    }

    /// Whether a wait for the socket to be writable would end at once. A poll of Tokio that
    /// does not end is then the turn of another task.
    pub(super) fn is_writable(&self, cx: &mut Context<'_>) -> bool {
        pin!(self.fd.writable()).poll(cx).is_ready()
    }

    /// Wakes every send that waits, to be tried again.
    pub(super) fn wake_senders(&self) {
        self.changed.notify_waiters();
        if let Some(waker) = lock(&self.polled).take() {
            waker.wake();
        }
    }

    /// Completes at the next `wake_senders` after this call.
    pub(super) fn changed(&self) -> Notified<'_> {
        self.changed.notified()
    }

    /// The next `wake_senders` wakes `waker`, and not the one of an earlier call.
    pub(super) fn wake_at_change(&self, waker: &Waker) {
        *lock(&self.polled) = Some(waker.clone());
    }
}
