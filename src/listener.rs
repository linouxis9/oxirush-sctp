//! `Listener`: accepts associations.
use crate::internal::{SocketCore, sys};
use crate::{BindxFlags, ConnectedSocket, SocketOptions};
use std::net::SocketAddr;
use std::os::fd::{AsFd, AsRawFd, BorrowedFd, RawFd};
use std::task::{Context, Poll};

/// A socket that accepts associations.
///
/// [`Socket::listen`][crate::Socket::listen] creates it. Each association gets its own
/// [`ConnectedSocket`]. To handle all associations with one socket, use a
/// [`OneToManyEndpoint`][crate::OneToManyEndpoint].
///
/// # Examples
///
/// ```no_run
/// # async fn serve(listener: oxirush_sctp::Listener) -> std::io::Result<()> {
/// loop {
///     let (association, peer) = listener.accept().await?;
///     tokio::spawn(async move {
///         // `None` ends the loop when the peer closes the association
///         while let Some(received) = association.recv().await? {
///             println!("{peer}: {received:?}");
///         }
///         std::io::Result::Ok(())
///     });
/// }
/// # }
/// ```
pub struct Listener {
    core: SocketCore,
}

impl std::fmt::Debug for Listener {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Listener")
            .field("local", &self.local_addr().ok())
            .field("fd", &self.as_raw_fd())
            .finish()
    }
}

impl Listener {
    /// Waits for the next association, and returns it with the address of the peer.
    ///
    /// The association inherits the options and the event subscriptions of the listener. Several tasks
    /// can call this at the same time.
    ///
    /// # Errors
    ///
    /// Any error of the kernel, such as too many open files. The listener still works, but the next call
    /// can fail at once: wait a moment before you call again.
    pub async fn accept(&self) -> std::io::Result<(ConnectedSocket, SocketAddr)> {
        let (core, address) = self.core.accept().await?;
        Ok((ConnectedSocket::from_core(core), address))
    }

    /// Polls for the next association, as [`accept`][Self::accept] waits for it.
    ///
    /// Only the task of the last call is woken.
    pub fn poll_accept(
        &self,
        cx: &mut Context<'_>,
    ) -> Poll<std::io::Result<(ConnectedSocket, SocketAddr)>> {
        self.core
            .poll_accept(cx)
            .map_ok(|(core, address)| (ConnectedSocket::from_core(core), address))
    }

    /// Returns the options of the listener.
    ///
    /// Associations inherit them. Set them before [`Socket::listen`][crate::Socket::listen]: an
    /// association that already waits for `accept` keeps the old values of most options.
    pub fn options(&self) -> SocketOptions<'_> {
        SocketOptions { core: &self.core }
    }

    /// Returns the local address.
    ///
    /// This is one of the addresses if there are several, and the wildcard address if the socket is
    /// bound to it or is not bound. [`local_addrs`][Self::local_addrs] returns all of them.
    pub fn local_addr(&self) -> std::io::Result<SocketAddr> {
        sys::local_addr(self.as_fd())
    }

    /// Adds local addresses to the listener, or removes them.
    pub fn bindx(&self, addrs: &[SocketAddr], flags: BindxFlags) -> std::io::Result<()> {
        sys::sctp_bindx_internal(self.as_fd(), addrs, flags)
    }

    /// Returns the addresses that the listener is bound to.
    pub fn local_addrs(&self) -> std::io::Result<Vec<SocketAddr>> {
        sys::sctp_getladdrs_internal(self.as_fd(), 0)
    }

    pub(crate) fn from_core(core: SocketCore) -> Self {
        Self { core }
    }
}

/// Keep the descriptor nonblocking.
impl AsRawFd for Listener {
    fn as_raw_fd(&self) -> RawFd {
        self.core.as_raw_fd()
    }
}
impl AsFd for Listener {
    fn as_fd(&self) -> BorrowedFd<'_> {
        self.core.as_fd()
    }
}
