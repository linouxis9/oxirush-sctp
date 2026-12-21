//! The registered descriptor of a socket, and how a send waits on it.
use std::future::poll_fn;
use std::os::fd::OwnedFd;
use std::pin::{Pin, pin};
use std::sync::{Arc, OnceLock};
use std::task::{Context, Poll};
use tokio::io::Interest;
use tokio::io::unix::AsyncFd;
use tokio::sync::Notify;

#[derive(Debug)]
pub(super) struct Io {
    pub(super) fd: AsyncFd<OwnedFd>,
    // What a send that waits for room waits for beside it: a change after which the send must
    // be tried again. The kernel does not say each time that the socket is writable then.
    changed: Notify,
    // The socket of an endpoint, registered again for a send that waits: a change of an
    // association makes it readable. The send can then clear that it is readable, which `recv`
    // relies on in `fd`.
    changes: OnceLock<AsyncFd<OwnedFd>>,
}

impl Io {
    pub(super) fn new(fd: OwnedFd) -> std::io::Result<Self> {
        let fd = register(fd, Interest::READABLE | Interest::WRITABLE)?;
        Ok(Self {
            fd,
            changed: Notify::new(),
            changes: OnceLock::new(),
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

    /// Has the next waits of `wait_to_send` wait for the changes of the associations too.
    /// Without a descriptor for it, a send learns of them when another task receives.
    pub(super) fn watch_changes(&self) {
        if self.changes.get().is_none()
            && tokio::runtime::Handle::try_current().is_ok()
            && let Ok(fd) = self.fd.get_ref().try_clone()
            && let Ok(fd) = register(fd, Interest::READABLE)
        {
            let _ = self.changes.set(fd);
        }
    }

    // Completes when a send that found no room may be taken, or fail, although the socket is
    // not writable: the socket has an error, an association has changed, or `wake_senders`
    // was called after the first poll.
    async fn wait_to_send(&self) {
        let mut told = pin!(self.changed.notified());
        let mut error = pin!(cleared(&self.fd, Interest::ERROR));
        let mut change = pin!(async {
            match self.changes.get() {
                Some(fd) => cleared(fd, Interest::READABLE).await,
                None => std::future::pending().await,
            }
        });
        poll_fn(|cx| {
            let ready = told.as_mut().poll(cx).is_ready()
                || error.as_mut().poll(cx).is_ready()
                || change.as_mut().poll(cx).is_ready();
            if ready {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        })
        .await;
    }
}

// Waits for `interest`, and clears it: the caller tries its call after that.
async fn cleared(fd: &AsyncFd<OwnedFd>, interest: Interest) {
    if let Ok(mut guard) = fd.ready(interest).await {
        guard.clear_ready();
    }
}

fn register(fd: OwnedFd, interest: Interest) -> std::io::Result<AsyncFd<OwnedFd>> {
    // Tokio 1.53.3 deprecates `AsyncFd::with_interest` for a value that may close its
    // descriptor while it is registered. An `OwnedFd` keeps it open until the `AsyncFd` drops
    // it, after the registration. `AsyncFd::register`, which says so, is not in the versions
    // of Tokio before it, which the crate takes.
    #[allow(deprecated)]
    AsyncFd::with_interest(fd, interest)
}

/// What a send that found no room waits for, once it waits.
#[derive(Default)]
pub(super) struct Wait(Option<Pin<Box<dyn Future<Output = ()> + Send>>>);

impl Wait {
    /// `Ready` when the send is to be tried again: at the first poll, because what changed
    /// before it is not told, and then as `Io::wait_to_send` says.
    pub(super) fn poll(&mut self, io: &Arc<Io>, cx: &mut Context<'_>) -> Poll<()> {
        let begins = self.0.is_none();
        let wait = self.0.get_or_insert_with(|| {
            let io = io.clone();
            Box::pin(async move { io.wait_to_send().await })
        });
        if wait.as_mut().poll(cx).is_ready() {
            self.0 = None;
        } else if !begins {
            return Poll::Pending;
        }
        Poll::Ready(())
    }
}

impl std::fmt::Debug for Wait {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("Wait").field(&self.0.is_some()).finish()
    }
}

#[cfg(test)]
mod tests {
    use crate::SocketToAssociation::{self, OneToMany, OneToOne};
    use crate::internal::{SocketCore, sys};
    use std::os::fd::AsFd;
    use std::task::Poll;

    /// A socket bound to an address of the loopback interface, and that address.
    fn bound(style: SocketToAssociation) -> (SocketCore, std::net::SocketAddr) {
        let core = SocketCore::new(libc::AF_INET, style).unwrap();
        let any_port = "127.0.0.1:0".parse().unwrap();
        sys::sctp_bindx_internal(core.as_fd(), &[any_port], crate::BindxFlags::Add).unwrap();
        let address = sys::local_addr(core.as_fd()).unwrap();
        (core, address)
    }

    /// Each of the three reasons to try a send again ends the wait by itself.
    #[test]
    fn a_wait_to_send_ends_for_each_reason() {
        crate::bounded(|| async {
            for reason in ["told", "an error", "a change"] {
                let style = if reason == "a change" {
                    OneToMany
                } else {
                    OneToOne
                };
                let (core, address) = bound(style);
                if style == OneToMany {
                    sys::sctp_listen_internal(core.as_fd(), 1).unwrap();
                    core.io.watch_changes();
                }
                let mut wait = std::pin::pin!(core.io.wait_to_send());
                std::future::poll_fn(|cx| {
                    assert!(wait.as_mut().poll(cx).is_pending(), "{reason}");
                    Poll::Ready(())
                })
                .await;
                let (peer, closed) = bound(OneToOne);
                match reason {
                    "told" => core.io.wake_senders(),
                    // Nothing listens there: the connection is refused
                    "an error" => {
                        sys::initiate_connect(core.as_fd(), &[closed]).unwrap();
                    }
                    _ => {
                        sys::initiate_connect(peer.as_fd(), &[address]).unwrap();
                    }
                }
                wait.await;
            }
        });
    }
}
