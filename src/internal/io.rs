//! The registered descriptor of a socket, and how a send waits on it.
use super::lock;
use std::future::poll_fn;
use std::os::fd::OwnedFd;
use std::pin::{Pin, pin};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use tokio::io::Interest;
use tokio::io::unix::AsyncFd;
use tokio::sync::Notify;
use tokio::sync::futures::Notified;

#[derive(Debug)]
pub(super) struct Io {
    pub(super) fd: AsyncFd<OwnedFd>,
    // What a send that waits for room waits for beside it: a change after which the send must
    // be tried again. The kernel does not say each time that the socket is writable then.
    changed: Notify,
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
    }

    /// Completes at the next `wake_senders` after this call.
    pub(super) fn changed(&self) -> Notified<'_> {
        self.changed.notified()
    }

    // Completes when a send may be taken, or fail: the socket is writable or has an error, or
    // `wake_senders` was called after the first poll.
    async fn wait_to_send(&self) {
        let mut changed = pin!(self.changed());
        let mut ready = pin!(self.fd.ready(Interest::WRITABLE | Interest::ERROR));
        poll_fn(|cx| {
            if changed.as_mut().poll(cx).is_ready() {
                return Poll::Ready(());
            }
            ready.as_mut().poll(cx).map(|guard| {
                // The send that follows takes the error
                if let Ok(mut guard) = guard
                    && !guard.ready().is_writable()
                {
                    guard.clear_ready();
                }
            })
        })
        .await;
    }
}

/// The wait of the last `poll_send` that had to wait, if any did.
#[derive(Default)]
pub(super) struct PolledWait(Mutex<Option<Pin<Box<dyn Future<Output = ()> + Send>>>>);

impl PolledWait {
    /// Waits until a send may be taken, or fail. `Ready` too when the wait begins, because
    /// what changed before is not told: the send is tried after it.
    pub(super) fn poll(&self, io: &Arc<Io>, cx: &mut Context<'_>) -> Poll<()> {
        let mut wait = lock(&self.0);
        let begins = wait.is_none();
        let polled = wait.get_or_insert_with(|| {
            let io = io.clone();
            Box::pin(async move { io.wait_to_send().await })
        });
        if polled.as_mut().poll(cx).is_ready() {
            *wait = None;
        } else if !begins {
            return Poll::Pending;
        }
        Poll::Ready(())
    }
}

impl std::fmt::Debug for PolledWait {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("PolledWait")
    }
}
