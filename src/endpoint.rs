//! `OneToManyEndpoint`: a socket with many associations.
use crate::internal::{SocketCore, sys};
use crate::{
    AssociationId, BindxFlags, ConnStatus, ConnectedSocket, NotificationOrData, SendOptions,
    SocketOptions,
};
use std::net::SocketAddr;
use std::os::fd::{AsFd, AsRawFd, BorrowedFd, RawFd};
use std::task::{Context, Poll};

/// A socket with many associations.
///
/// [`Socket::into_endpoint`][crate::Socket::into_endpoint] creates it. It accepts every association
/// by itself. Each message has the ID of its association
/// ([`ReceivedData::assoc_id`][crate::ReceivedData]).
///
/// To learn when an association starts or ends, subscribe to
/// [`Event::Association`][crate::Event::Association]. An endpoint reports it in no other way.
///
/// The associations share the buffers of the socket, so one slow peer can block the others. With a
/// [`Listener`][crate::Listener], each association has its own buffers.
///
/// The kernel settings `net.sctp.sndbuf_policy=1` and `net.sctp.rcvbuf_policy=1` do the same for an
/// endpoint. They count for the sockets that you create after you set them. With the first one, `send`
/// needs the time driver of the Tokio runtime.
///
/// Call [`recv`][Self::recv] in a loop even if you only send. What arrives stays in the receive buffer
/// until you read it, and a full buffer blocks every association.
///
/// Read everything before you drop the endpoint. One unread message is enough for Linux to abort every
/// association, and messages that you sent can be lost.
///
/// # Examples
///
/// ```
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> std::io::Result<()> {
/// use oxirush_sctp::{NotificationOrData, SendOptions, Socket, SocketToAssociation};
///
/// let socket = Socket::new_v4(SocketToAssociation::OneToMany)?;
/// socket.bind("127.0.0.1:0".parse().unwrap())?;
/// let endpoint = socket.into_endpoint(5)?;
/// # let client = Socket::new_v4(SocketToAssociation::OneToOne)?;
/// # let client = client.connect(endpoint.local_addr()?).await?;
/// # client.send(b"request", SendOptions::default()).await?;
///
/// // Answer on the association of the message
/// if let NotificationOrData::Data(message) = endpoint.recv().await? {
///     endpoint.send(message.assoc_id, b"answer", SendOptions::new()).await?;
/// }
/// # Ok(())
/// # }
/// ```
pub struct OneToManyEndpoint {
    core: SocketCore,
}

impl std::fmt::Debug for OneToManyEndpoint {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OneToManyEndpoint")
            .field("local", &self.local_addr().ok())
            .field("fd", &self.as_raw_fd())
            .finish()
    }
}

impl OneToManyEndpoint {
    /// Returns the options of the socket.
    pub fn options(&self) -> SocketOptions<'_> {
        SocketOptions { core: &self.core }
    }

    /// Starts an association, and returns its ID.
    ///
    /// `addrs` are the addresses of one peer. This does not wait for the association. Subscribe to
    /// [`Event::Association`][crate::Event::Association] to learn whether it comes up.
    ///
    /// # Errors
    ///
    /// - `InvalidInput`: `addrs` is empty, the ports differ, or an address is IPv6 and the socket is
    ///   IPv4.
    /// - Any error of the kernel, for example if the endpoint already has an association with this
    ///   peer.
    pub fn connect(&self, addrs: &[SocketAddr]) -> std::io::Result<AssociationId> {
        sys::initiate_connect(self.as_fd(), addrs)
    }

    /// Receives the next message or notification of any association.
    ///
    /// A message is always whole. If you drop the future, no message is lost. Several tasks can call
    /// this at the same time.
    ///
    /// # Errors
    ///
    /// `InvalidData`: a message was longer than [`max_message_size`][SocketOptions::max_message_size],
    /// and was discarded. The next call returns the next message.
    pub async fn recv(&self) -> std::io::Result<NotificationOrData> {
        // A one-to-many socket has no end of stream: its associations end in notifications
        self.core.recv().await?.ok_or_else(shut_down)
    }

    /// Polls for the next message or notification, as [`recv`][Self::recv] waits for it.
    ///
    /// Only the task of the last call is woken.
    pub fn poll_recv(&self, cx: &mut Context<'_>) -> Poll<std::io::Result<NotificationOrData>> {
        self.core
            .poll_recv(cx)
            .map(|received| received?.ok_or_else(shut_down))
    }

    /// Polls to send a message, as [`send`][Self::send] sends it.
    ///
    /// Only the task of the last call is woken.
    pub fn poll_send(
        &self,
        cx: &mut Context<'_>,
        assoc_id: AssociationId,
        payload: &[u8],
        options: SendOptions,
    ) -> Poll<std::io::Result<()>> {
        self.core.poll_send(cx, None, assoc_id, payload, options)
    }

    /// Polls to send a message, as [`send_to`][Self::send_to] sends it.
    ///
    /// Only the task of the last call is woken.
    pub fn poll_send_to(
        &self,
        cx: &mut Context<'_>,
        address: SocketAddr,
        payload: &[u8],
        options: SendOptions,
    ) -> Poll<std::io::Result<()>> {
        self.core.poll_send(cx, Some(address), 0, payload, options)
    }

    /// Sends a message on the association `assoc_id`.
    ///
    /// It waits while the send buffer is full. If you drop the future before it completes, nothing is
    /// sent. Several tasks can call this at the same time.
    ///
    /// While a long message of another peer is half received, a `send` that waits learns that its
    /// association shuts down only when somebody calls [`recv`][Self::recv].
    ///
    /// # Errors
    ///
    /// - `InvalidInput`: the payload is empty, the association does not have the stream, or the message
    ///   is longer than the send buffer.
    /// - `BrokenPipe`: the endpoint does not have the association, or the association shuts down.
    /// - `OutOfMemory`: Linux has no memory for the message now. A later call can succeed.
    pub async fn send(
        &self,
        assoc_id: AssociationId,
        payload: &[u8],
        options: SendOptions,
    ) -> std::io::Result<()> {
        self.core.send(None, assoc_id, payload, options).await
    }

    /// Sends a message to an address.
    ///
    /// If the endpoint has no association with this address, the kernel starts one. If the peer does not
    /// answer, the message is lost, and this returns no error. Use [`connect`][Self::connect] to learn
    /// which peer does not answer. Several tasks can call this at the same time.
    ///
    /// # Errors
    ///
    /// - `InvalidInput`: the payload is empty, the association does not have the stream, the message is
    ///   longer than the send buffer, or the address is IPv6 and the socket is IPv4.
    /// - `BrokenPipe`: the association with this address shuts down.
    pub async fn send_to(
        &self,
        address: SocketAddr,
        payload: &[u8],
        options: SendOptions,
    ) -> std::io::Result<()> {
        self.core.send(Some(address), 0, payload, options).await
    }

    /// Sends several messages, and returns how many were sent.
    ///
    /// Each message has the ID of its association. It works as
    /// [`ConnectedSocket::send_many`][crate::ConnectedSocket::send_many] does. Group the messages of
    /// one association: the kernel can then put them in one packet.
    pub async fn send_many(
        &self,
        messages: &[(AssociationId, &[u8], SendOptions)],
    ) -> std::io::Result<usize> {
        self.core.send_many(messages).await
    }

    /// Receives up to `limit` messages and notifications of any association, and returns how many.
    ///
    /// It waits for the first one, and appends them to `out`.
    ///
    /// # Errors
    ///
    /// The same as for [`recv`][Self::recv]. If a message was too long, the messages before it are
    /// returned first, and the next call returns the error.
    pub async fn recv_many(
        &self,
        out: &mut Vec<NotificationOrData>,
        limit: usize,
    ) -> std::io::Result<usize> {
        // A one-to-many socket has no end of stream, which is 0 for a connected socket: its
        // associations end in notifications
        self.core.recv_many(out, limit).await
    }

    /// Shuts one association down. What you sent is delivered first.
    ///
    /// This does not wait. Subscribe to [`Event::Association`][crate::Event::Association] to learn when
    /// the association has ended.
    ///
    /// # Errors
    ///
    /// `BrokenPipe`: the endpoint does not have the association.
    pub fn shutdown(&self, assoc_id: AssociationId) -> std::io::Result<()> {
        self.core
            .send_control(crate::consts::SCTP_EOF, assoc_id, &[])
    }

    /// Aborts one association. Messages that were not delivered are lost.
    ///
    /// The peer gets `reason` in [`AssociationChange::info`][crate::AssociationChange], after a header
    /// of 4 octets.
    ///
    /// # Errors
    ///
    /// `BrokenPipe`: the endpoint does not have the association.
    pub fn abort(&self, assoc_id: AssociationId, reason: &[u8]) -> std::io::Result<()> {
        self.core
            .send_control(crate::consts::SCTP_ABORT, assoc_id, reason)
    }

    /// Moves an association to its own socket.
    ///
    /// Messages that you have not received yet move with it.
    ///
    /// # Errors
    ///
    /// - `NotFound`: the endpoint does not have the association.
    /// - `InvalidInput`: the endpoint has received a part of a message of this association. Receive the
    ///   whole message first.
    ///
    /// # Examples
    ///
    /// ```
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() -> std::io::Result<()> {
    /// use oxirush_sctp::{NotificationOrData, SendOptions, Socket, SocketToAssociation};
    ///
    /// let socket = Socket::new_v4(SocketToAssociation::OneToMany)?;
    /// socket.bind("127.0.0.1:0".parse().unwrap())?;
    /// let endpoint = socket.into_endpoint(16)?;
    /// let peer = Socket::new_v4(SocketToAssociation::OneToOne)?;
    /// let peer = peer.connect(endpoint.local_addr()?).await?;
    /// peer.send(b"ping", SendOptions::new()).await?;
    ///
    /// // Give the association of the message its own socket
    /// let NotificationOrData::Data(message) = endpoint.recv().await? else { unreachable!() };
    /// let association = endpoint.peeloff(message.assoc_id)?;
    /// association.send(b"pong", SendOptions::new()).await?;
    /// let Some(NotificationOrData::Data(answer)) = peer.recv().await? else { unreachable!() };
    /// assert_eq!(answer.payload, b"pong");
    /// # Ok(())
    /// # }
    /// ```
    pub fn peeloff(&self, assoc_id: AssociationId) -> std::io::Result<ConnectedSocket> {
        Ok(ConnectedSocket::from_core(self.core.peeloff(assoc_id)?))
    }

    /// Returns the local address.
    ///
    /// This is one of the addresses if there are several, and the wildcard address if the socket is
    /// bound to it or is not bound. [`local_addrs`][Self::local_addrs] with the ID 0 returns all of
    /// them.
    pub fn local_addr(&self) -> std::io::Result<SocketAddr> {
        sys::local_addr(self.as_fd())
    }

    /// Adds local addresses to the endpoint, or removes them.
    ///
    /// Later associations use the new addresses. One that is up changes only if the kernel setting
    /// `net.sctp.addip_enable` is 1 on both sides. The default is 0.
    pub fn bindx(&self, addrs: &[SocketAddr], flags: BindxFlags) -> std::io::Result<()> {
        sys::sctp_bindx_internal(self.as_fd(), addrs, flags)
    }

    /// Returns the addresses of the peer of an association.
    ///
    /// # Errors
    ///
    /// `InvalidInput`: the endpoint does not have the association.
    pub fn peer_addrs(&self, assoc_id: AssociationId) -> std::io::Result<Vec<SocketAddr>> {
        sys::sctp_getpaddrs_internal(self.as_fd(), assoc_id)
    }

    /// Returns the local addresses of an association.
    ///
    /// With the ID 0, returns the addresses that the endpoint is bound to.
    ///
    /// # Errors
    ///
    /// `InvalidInput`: the endpoint does not have the association.
    pub fn local_addrs(&self, assoc_id: AssociationId) -> std::io::Result<Vec<SocketAddr>> {
        sys::sctp_getladdrs_internal(self.as_fd(), assoc_id)
    }

    /// Returns the status of an association.
    ///
    /// # Errors
    ///
    /// `InvalidInput`: the endpoint does not have the association.
    pub fn status(&self, assoc_id: AssociationId) -> std::io::Result<ConnStatus> {
        sys::sctp_get_status_internal(self.as_fd(), assoc_id)
    }

    /// Returns the state of each path of an association. There is one path for each address of the
    /// peer.
    ///
    /// # Errors
    ///
    /// `InvalidInput`: the endpoint does not have the association.
    pub fn paths(&self, assoc_id: AssociationId) -> std::io::Result<Vec<crate::PeerAddress>> {
        self.peer_addrs(assoc_id)?
            .into_iter()
            .map(|address| self.options().peer_address_info(assoc_id, address))
            .collect()
    }

    pub(crate) fn from_core(core: SocketCore) -> Self {
        Self { core }
    }
}

// What a receive of a one-to-many socket that was shut down for reading returns.
fn shut_down() -> std::io::Error {
    std::io::Error::new(
        std::io::ErrorKind::UnexpectedEof,
        "the socket was shut down for reading",
    )
}

/// Keep the descriptor nonblocking.
impl AsRawFd for OneToManyEndpoint {
    fn as_raw_fd(&self) -> RawFd {
        self.core.as_raw_fd()
    }
}
impl AsFd for OneToManyEndpoint {
    fn as_fd(&self) -> BorrowedFd<'_> {
        self.core.as_fd()
    }
}
