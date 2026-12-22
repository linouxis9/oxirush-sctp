//! `Socket`: a new socket, before it listens or connects.
use crate::internal::{SocketCore, sys};
use crate::{
    BindxFlags, ConnectedSocket, Listener, OneToManyEndpoint, SocketOptions, SocketToAssociation,
};
use std::net::SocketAddr;
use std::os::fd::{AsFd, AsRawFd, BorrowedFd, RawFd};

/// A new SCTP socket, before it listens or connects.
///
/// Set its options and bind it first. Then turn it into a [`Listener`], a [`ConnectedSocket`] or a
/// [`OneToManyEndpoint`].
///
/// # Examples
///
/// ```
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> std::io::Result<()> {
/// use oxirush_sctp::{Socket, SocketToAssociation};
///
/// let socket = Socket::new_v4(SocketToAssociation::OneToOne)?;
/// socket.bind("127.0.0.1:0".parse().unwrap())?;
/// let listener = socket.listen(5)?;
///
/// let client = Socket::new_v4(SocketToAssociation::OneToOne)?;
/// let association = client.connect(listener.local_addr()?).await?;
/// let (_accepted, peer) = listener.accept().await?;
/// assert_eq!(association.local_addr()?, peer);
/// # Ok(())
/// # }
/// ```
pub struct Socket {
    core: SocketCore,
}

impl std::fmt::Debug for Socket {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Socket")
            .field("local", &self.local_addr().ok())
            .field("fd", &self.as_raw_fd())
            .finish()
    }
}

impl Socket {
    /// Creates an IPv4 socket.
    ///
    /// # Errors
    ///
    /// - `EPROTONOSUPPORT`, or `ESOCKTNOSUPPORT` for a one-to-many socket: the kernel has no SCTP. Run
    ///   `modprobe sctp`.
    ///
    /// # Panics
    ///
    /// Panics outside a Tokio runtime with the I/O driver enabled.
    pub fn new_v4(style: SocketToAssociation) -> std::io::Result<Self> {
        Ok(Self {
            core: SocketCore::new(libc::AF_INET, style)?,
        })
    }

    /// Creates an IPv6 socket.
    ///
    /// It also handles IPv4 addresses, unless you set `IPV6_V6ONLY` on it. It returns them as
    /// `::ffff:192.0.2.1`. [`IpAddr::to_canonical`][std::net::IpAddr::to_canonical] converts them.
    ///
    /// # Errors
    ///
    /// The same as for [`new_v4`][Self::new_v4].
    ///
    /// # Panics
    ///
    /// Panics outside a Tokio runtime with the I/O driver enabled.
    pub fn new_v6(style: SocketToAssociation) -> std::io::Result<Self> {
        Ok(Self {
            core: SocketCore::new(libc::AF_INET6, style)?,
        })
    }

    /// Returns the options of the socket.
    ///
    /// The socket keeps them when it becomes a listener, an association or an endpoint.
    pub fn options(&self) -> SocketOptions<'_> {
        SocketOptions { core: &self.core }
    }

    /// Binds the socket to one address.
    ///
    /// With port 0, the kernel chooses a port.
    pub fn bind(&self, addr: SocketAddr) -> std::io::Result<()> {
        self.bindx(&[addr], BindxFlags::Add)
    }

    /// Returns the local address.
    ///
    /// This is one of the addresses if there are several, and the wildcard address if the socket is
    /// bound to it or is not bound. [`local_addrs`][Self::local_addrs] returns all of them.
    pub fn local_addr(&self) -> std::io::Result<SocketAddr> {
        sys::local_addr(self.as_fd())
    }

    /// Adds local addresses to the socket, or removes them.
    ///
    /// All the addresses must have the same port. With port 0, the kernel chooses one port for all of
    /// them.
    ///
    /// # Examples
    ///
    /// ```
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() -> std::io::Result<()> {
    /// use oxirush_sctp::{BindxFlags, Socket, SocketToAssociation};
    ///
    /// // Two addresses of the host, on the one port that the kernel chooses
    /// let socket = Socket::new_v4(SocketToAssociation::OneToOne)?;
    /// let addresses = ["127.0.0.1:0".parse().unwrap(), "127.0.0.2:0".parse().unwrap()];
    /// socket.bindx(&addresses, BindxFlags::Add)?;
    /// let bound = socket.local_addrs()?;
    /// assert_eq!(bound.len(), 2);
    /// assert_eq!(bound[0].port(), bound[1].port());
    /// # Ok(())
    /// # }
    /// ```
    pub fn bindx(&self, addrs: &[SocketAddr], flags: BindxFlags) -> std::io::Result<()> {
        sys::sctp_bindx_internal(self.as_fd(), addrs, flags)
    }

    /// Returns the addresses that the socket is bound to.
    pub fn local_addrs(&self) -> std::io::Result<Vec<SocketAddr>> {
        sys::sctp_getladdrs_internal(self.as_fd(), 0)
    }

    /// Starts to listen, and returns the listener.
    ///
    /// `backlog` is the number of associations that can wait to be accepted. It must be at least 1.
    ///
    /// # Errors
    ///
    /// - `InvalidInput`: `backlog` is 0, or the socket is one-to-many. Use [`into_endpoint`][Self::into_endpoint].
    /// - Any error of the kernel, such as `AddrInUse`.
    pub fn listen(self, backlog: i32) -> std::io::Result<Listener> {
        self.core
            .require_style(SocketToAssociation::OneToOne, "listen")?;
        sys::sctp_listen_internal(self.as_fd(), backlog)?;
        Ok(Listener::from_core(self.core))
    }

    /// Turns a one-to-many socket into an endpoint.
    ///
    /// The endpoint accepts associations, and can start others. `backlog` must be at least 1. It does
    /// not limit the number of associations.
    ///
    /// # Errors
    ///
    /// - `InvalidInput`: `backlog` is 0, or the socket is one-to-one. Use [`listen`][Self::listen] or
    ///   [`connect`][Self::connect].
    /// - Any error of the kernel, such as `AddrInUse`.
    ///
    /// # Examples
    ///
    /// ```
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() -> std::io::Result<()> {
    /// use oxirush_sctp::{Socket, SocketToAssociation};
    ///
    /// // One socket for all the associations
    /// let socket = Socket::new_v4(SocketToAssociation::OneToMany)?;
    /// socket.bind("127.0.0.1:0".parse().unwrap())?;
    /// let endpoint = socket.into_endpoint(16)?;
    ///
    /// // A peer of one association connects to it as to a listener
    /// let peer = Socket::new_v4(SocketToAssociation::OneToOne)?;
    /// let peer = peer.connect(endpoint.local_addr()?).await?;
    /// assert_eq!(peer.peer_addrs()?, [endpoint.local_addr()?]);
    ///
    /// // A one-to-one socket has no endpoint
    /// let socket = Socket::new_v4(SocketToAssociation::OneToOne)?;
    /// assert_eq!(socket.into_endpoint(16).unwrap_err().kind(), std::io::ErrorKind::InvalidInput);
    /// # Ok(())
    /// # }
    /// ```
    pub fn into_endpoint(self, backlog: i32) -> std::io::Result<OneToManyEndpoint> {
        self.core
            .require_style(SocketToAssociation::OneToMany, "into_endpoint")?;
        sys::sctp_listen_internal(self.as_fd(), backlog)?;
        Ok(OneToManyEndpoint::from_core(self.core))
    }

    /// Connects to `addr`, and returns when the association is up.
    ///
    /// If the socket is not bound, it offers every address of the host to the peer. Call
    /// [`bind`][Self::bind] first to offer one address only.
    ///
    /// If you drop the future, the socket is closed.
    ///
    /// # Errors
    ///
    /// - `InvalidInput`: the socket is one-to-many, `addr` is a wildcard address, or `addr` is an IPv6
    ///   address and the socket is IPv4.
    /// - `ConnectionRefused`: no socket listens at `addr`.
    /// - `TimedOut`: the peer does not answer. By default this takes about 6 minutes. To give up earlier,
    ///   use `tokio::time::timeout`, or [`set_init_params`][SocketOptions::set_init_params] and
    ///   [`set_rto_info`][SocketOptions::set_rto_info].
    ///
    /// # Examples
    ///
    /// ```
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// use oxirush_sctp::{Socket, SocketToAssociation};
    ///
    /// let socket = Socket::new_v4(SocketToAssociation::OneToOne)?;
    /// socket.bind("127.0.0.1:0".parse()?)?;
    /// let listener = socket.listen(5)?;
    ///
    /// // The association is up when `connect` returns
    /// let gnb = Socket::new_v4(SocketToAssociation::OneToOne)?;
    /// let association = gnb.connect(listener.local_addr()?).await?;
    /// assert_eq!(association.peer_addrs()?, [listener.local_addr()?]);
    /// let (_amf, _) = listener.accept().await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn connect(self, addr: SocketAddr) -> std::io::Result<ConnectedSocket> {
        self.connectx(&[addr]).await
    }

    /// Connects to a peer that has several addresses.
    ///
    /// The association is up when this returns. It uses the other addresses if one fails. All the
    /// addresses must have the same port.
    ///
    /// If you drop the future, the socket is closed.
    ///
    /// # Errors
    ///
    /// The same as for [`connect`][Self::connect], and `InvalidInput` if `addrs` is empty or the ports
    /// differ.
    ///
    /// # Examples
    ///
    /// ```
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() -> std::io::Result<()> {
    /// use oxirush_sctp::{BindxFlags, Socket, SocketToAssociation};
    ///
    /// // A server on two addresses
    /// let server = Socket::new_v4(SocketToAssociation::OneToOne)?;
    /// let addresses = ["127.0.0.1:0".parse().unwrap(), "127.0.0.2:0".parse().unwrap()];
    /// server.bindx(&addresses, BindxFlags::Add)?;
    /// let listener = server.listen(5)?;
    ///
    /// // A client bound to one address, which gives both of the server: two paths
    /// let client = Socket::new_v4(SocketToAssociation::OneToOne)?;
    /// client.bind("127.0.0.1:0".parse().unwrap())?;
    /// let client = client.connectx(&listener.local_addrs()?).await?;
    /// assert_eq!(client.peer_addrs()?.len(), 2);
    /// # Ok(())
    /// # }
    /// ```
    pub async fn connectx(self, addrs: &[SocketAddr]) -> std::io::Result<ConnectedSocket> {
        let core = self.core.connect(addrs).await?;
        Ok(ConnectedSocket::from_core(core))
    }
}

/// Keep the descriptor nonblocking.
impl AsRawFd for Socket {
    fn as_raw_fd(&self) -> RawFd {
        self.core.as_raw_fd()
    }
}
impl AsFd for Socket {
    fn as_fd(&self) -> BorrowedFd<'_> {
        self.core.as_fd()
    }
}
