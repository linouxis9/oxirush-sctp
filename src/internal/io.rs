//! The registered descriptor of a socket, and how a send waits on it.
use std::future::poll_fn;
use std::os::fd::OwnedFd;
use std::pin::{Pin, pin};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::io::Interest;
use tokio::io::unix::AsyncFd;
use tokio::runtime::Handle;
use tokio::sync::Notify;

#[derive(Debug)]
pub(super) struct Io {
    pub(super) fd: AsyncFd<OwnedFd>,
    // What a send that waits for room waits for beside it: a change after which the send must
    // be tried again. The kernel does not say each time that the socket is writable then.
    changed: Notify,
    // The socket of an endpoint, or one that it peeled off, registered again for a send that
    // waits: a change of an association makes it readable. The send can then clear that it is
    // readable, which `recv` relies on in `fd`.
    changes: OnceLock<AsyncFd<OwnedFd>>,
    // The runtime of `fd`, and so of `changes`: the send may wait on another one, whose end must
    // not end it.
    runtime: Handle,
    // Each association has a send buffer of its own (`net.sctp.sndbuf_policy`). Linux does not
    // say when one has room again while another is full: a timer tries a send that waits again.
    pub(super) by_timer: bool,
    // How many such changes there were, from 1. A send that finds no room compares it with what
    // it was before, once it waits.
    count: AtomicU64,
}

impl Io {
    pub(super) fn new(fd: OwnedFd) -> std::io::Result<Self> {
        let fd = register(fd, Interest::READABLE | Interest::WRITABLE)?;
        Ok(Self {
            fd,
            changed: Notify::new(),
            changes: OnceLock::new(),
            runtime: Handle::current(),
            by_timer: false,
            count: AtomicU64::new(1),
        })
    }

    /// Whether a wait for the socket to be writable would end at once. A poll of Tokio that
    /// does not end is then the turn of another task.
    pub(super) fn is_writable(&self, cx: &mut Context<'_>) -> bool {
        pin!(self.fd.writable()).poll(cx).is_ready()
    }

    /// Wakes every send that waits, to be tried again.
    pub(super) fn wake_senders(&self) {
        self.count.fetch_add(1, Ordering::SeqCst);
        self.changed.notify_waiters();
    }

    /// How many changes there were after which a send must be tried again.
    pub(super) fn count(&self) -> u64 {
        self.count.load(Ordering::SeqCst)
    }

    /// Has the next waits of `wait_to_send` wait for the changes of the associations too.
    pub(super) fn watch_changes(&self) -> std::io::Result<()> {
        if self.changes.get().is_none() {
            let _runtime = self.runtime.enter();
            let fd = register(self.fd.get_ref().try_clone()?, Interest::READABLE)?;
            let _ = self.changes.set(fd);
        }
        Ok(())
    }

    // Completes when a send that found no room may be taken, or fail, although the socket is
    // not writable: the socket has an error, an association has changed, `wake_senders` was
    // called after the first poll, the time `limit` is over, or, with `shutdown`, the peer has
    // shut the association down. It returns whether it was the last of these, which Tokio tells
    // again at each wait.
    async fn wait_to_send(&self, shutdown: bool, limit: Option<Duration>) -> bool {
        let mut told = pin!(self.changed.notified());
        let mut error = pin!(self.cleared(&self.fd, Interest::ERROR));
        let mut change = pin!(async {
            match self.changes.get() {
                Some(fd) => self.cleared(fd, Interest::READABLE).await,
                None => std::future::pending().await,
            }
        });
        let mut over = pin!(async {
            match limit {
                Some(limit) => tokio::time::sleep(limit).await,
                None => std::future::pending().await,
            }
        });
        // This interest has the closed read side without the messages that arrive: SCTP has no
        // priority data
        let mut closed = pin!(self.fd.ready(Interest::PRIORITY));
        poll_fn(|cx| {
            if shutdown && closed.as_mut().poll(cx).is_ready() {
                return Poll::Ready(true);
            }
            let ready = told.as_mut().poll(cx).is_ready()
                || error.as_mut().poll(cx).is_ready()
                || change.as_mut().poll(cx).is_ready()
                || over.as_mut().poll(cx).is_ready();
            if ready {
                Poll::Ready(false)
            } else {
                Poll::Pending
            }
        })
        .await
    }

    // Waits for `interest`, and clears it: the caller tries its call after that, and so does a
    // send that begins to wait meanwhile, by the count.
    async fn cleared(&self, fd: &AsyncFd<OwnedFd>, interest: Interest) {
        if let Ok(mut guard) = fd.ready(interest).await {
            self.count.fetch_add(1, Ordering::SeqCst);
            guard.clear_ready();
        }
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
pub(super) struct Wait {
    until: Option<Pin<Box<dyn Future<Output = bool> + Send>>>,
    // The send was told that the read side is closed.
    shutdown: bool,
    // How many times it has begun to wait.
    times: u32,
}

/// What a poll of a `Wait` found.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Waited {
    /// The send begins to wait. What changed before is not told.
    Begins,
    /// The send still waits.
    GoesOn,
    /// The send is to be tried again.
    Ends,
}

impl Wait {
    pub(super) fn has_begun(&self) -> bool {
        self.until.is_some()
    }

    /// `shutdown` is whether Linux closes the read side of this socket when the peer shuts down.
    pub(super) fn poll(&mut self, io: &Arc<Io>, shutdown: bool, cx: &mut Context<'_>) -> Waited {
        let begins = self.until.is_none();
        let shutdown = shutdown && !self.shutdown;
        let until = self.until.get_or_insert_with(|| {
            // From 1 ms to 128 ms: a peer that reads gives room soon
            let limit = Duration::from_millis(1 << self.times.min(7));
            self.times += 1;
            let io = io.clone();
            Box::pin(async move {
                io.wait_to_send(shutdown, io.by_timer.then_some(limit))
                    .await
            })
        });
        match until.as_mut().poll(cx) {
            Poll::Ready(shutdown) => {
                self.until = None;
                self.shutdown |= shutdown;
                Waited::Ends
            }
            Poll::Pending if begins => Waited::Begins,
            Poll::Pending => Waited::GoesOn,
        }
    }
}

impl std::fmt::Debug for Wait {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("Wait").field(&self.until.is_some()).finish()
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
            for reason in ["told", "an error", "a change", "a shutdown", "the time"] {
                let style = if reason == "a change" {
                    OneToMany
                } else {
                    OneToOne
                };
                let (core, address) = bound(style);
                if style == OneToMany {
                    sys::sctp_listen_internal(core.as_fd(), 1).unwrap();
                    core.hear_of_changes();
                }
                let accepted = (reason == "a shutdown").then(|| {
                    let (listener, address) = bound(OneToOne);
                    sys::sctp_listen_internal(listener.as_fd(), 1).unwrap();
                    sys::initiate_connect(core.as_fd(), &[address]).unwrap();
                    listener
                });
                let accepted = match &accepted {
                    Some(listener) => Some(listener.accept().await.unwrap()),
                    None => None,
                };
                let limit = (reason == "the time").then_some(std::time::Duration::from_millis(1));
                let mut wait = std::pin::pin!(core.io.wait_to_send(true, limit));
                std::future::poll_fn(|cx| {
                    assert!(wait.as_mut().poll(cx).is_pending(), "{reason}");
                    Poll::Ready(())
                })
                .await;
                let (peer, closed) = bound(OneToOne);
                match reason {
                    "told" => core.io.wake_senders(),
                    "the time" => {}
                    "a shutdown" => {
                        let (peer, _) = accepted.as_ref().unwrap();
                        peer.shutdown(std::net::Shutdown::Write).unwrap();
                    }
                    // Nothing listens there: the connection is refused
                    "an error" => {
                        sys::initiate_connect(core.as_fd(), &[closed]).unwrap();
                    }
                    _ => {
                        sys::initiate_connect(peer.as_fd(), &[address]).unwrap();
                    }
                }
                assert_eq!(wait.await, reason == "a shutdown");
            }
        });
    }
}
