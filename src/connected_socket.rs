//! `ConnectedSocket`: a socket with one association.
use crate::internal::{SocketCore, sys};
use crate::types::internal::SndInfoWire;
use crate::{
    BindxFlags, ConnStatus, NotificationOrData, PeerAddress, ReceivedData, SendOptions,
    SocketOptions,
};
use std::net::SocketAddr;
use std::os::fd::{AsFd, AsRawFd, BorrowedFd, OwnedFd, RawFd};
use std::task::{Context, Poll};

/// A socket with one association.
///
/// You get one from [`Socket::connect`][crate::Socket::connect],
/// [`Listener::accept`][crate::Listener::accept] or
/// [`OneToManyEndpoint::peeloff`][crate::OneToManyEndpoint::peeloff].
///
/// Share the socket in an `Arc` to send from one task and receive in another. `close` and `abort` take
/// the socket itself: get it back with `Arc::into_inner` when the other tasks have ended.
///
/// If you drop the socket, Linux closes the association in the background. If you have not read
/// everything, it aborts the association, and messages that you sent can be lost. Use
/// [`close`][Self::close] to close without loss.
///
/// # Examples
///
/// ```
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> std::io::Result<()> {
/// use oxirush_sctp::{NotificationOrData, SendOptions, Socket, SocketToAssociation};
/// # let socket = Socket::new_v4(SocketToAssociation::OneToOne)?;
/// # socket.bind("127.0.0.1:0".parse().unwrap())?;
/// # let listener = socket.listen(5)?;
/// # let client = Socket::new_v4(SocketToAssociation::OneToOne)?;
/// # let association = client.connect(listener.local_addr()?).await?;
/// # let (peer, _) = listener.accept().await?;
///
/// let options = SendOptions::new().stream(1).ppid(60);
/// association.send(b"request", options).await?;
/// match peer.recv().await? {
///     None => println!("closed"),
///     Some(NotificationOrData::Data(message)) => {
///         assert_eq!((message.stream, message.ppid), (1, 60));
///     }
///     Some(other) => println!("{other:?}"),
/// }
/// # Ok(())
/// # }
/// ```
pub struct ConnectedSocket {
    core: SocketCore,
}

impl std::fmt::Debug for ConnectedSocket {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ConnectedSocket")
            .field("local", &self.local_addr().ok())
            .field(
                "peer",
                &self
                    .peer_addrs()
                    .ok()
                    .and_then(|peer| peer.into_iter().next()),
            )
            .field("fd", &self.as_raw_fd())
            .finish()
    }
}

/// Takes a descriptor of a connected one-to-one SCTP socket. It must be nonblocking.
///
/// It fails for another type of socket, such as one that was peeled off a one-to-many socket. The
/// descriptor is then closed.
impl TryFrom<OwnedFd> for ConnectedSocket {
    type Error = std::io::Error;

    fn try_from(fd: OwnedFd) -> std::io::Result<Self> {
        if sys::socket_type(fd.as_fd())? != libc::SOCK_STREAM {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "invalid type of socket: expected SOCK_STREAM",
            ));
        }
        let core = SocketCore::import(fd)?;
        Ok(Self { core })
    }
}

impl ConnectedSocket {
    /// Returns the options of the socket.
    pub fn options(&self) -> SocketOptions<'_> {
        SocketOptions { core: &self.core }
    }

    /// Shuts the association down.
    ///
    /// `how` is a [`std::net::Shutdown`]:
    ///
    /// | `how` | Effect |
    /// |-------|--------|
    /// | `Write` | What you sent is delivered. [`recv`][Self::recv] returns the last messages of the peer, then `None` |
    /// | `Read` | `recv` returns the messages that had arrived, then `None`. Later messages of the peer are lost. You can still send |
    /// | `Both` | Both of the above |
    ///
    /// SCTP has no half-closed state: after `Write`, the peer cannot go on sending.
    pub fn shutdown(&self, how: std::net::Shutdown) -> std::io::Result<()> {
        self.core.shutdown(how)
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
    /// The association changes only if the kernel setting `net.sctp.addip_enable` is 1 on both sides.
    /// The default is 0.
    pub fn bindx(&self, addrs: &[SocketAddr], flags: BindxFlags) -> std::io::Result<()> {
        sys::sctp_bindx_internal(self.as_fd(), addrs, flags)
    }

    /// Returns the addresses of the peer.
    ///
    /// # Errors
    ///
    /// `InvalidInput`: the association has ended. Keep the address that
    /// [`accept`][crate::Listener::accept] returned if you need it later.
    pub fn peer_addrs(&self) -> std::io::Result<Vec<SocketAddr>> {
        sys::sctp_getpaddrs_internal(self.as_fd(), 0)
    }

    /// Returns the local addresses of the socket.
    pub fn local_addrs(&self) -> std::io::Result<Vec<SocketAddr>> {
        sys::sctp_getladdrs_internal(self.as_fd(), 0)
    }

    /// Returns the status of the association, such as its state and its number of streams.
    ///
    /// # Errors
    ///
    /// `InvalidInput`: the association has ended.
    ///
    /// # Examples
    ///
    /// ```
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() -> std::io::Result<()> {
    /// use oxirush_sctp::{ConnState, InitParams, Socket, SocketToAssociation};
    /// # let socket = Socket::new_v4(SocketToAssociation::OneToOne)?;
    /// # socket.bind("127.0.0.1:0".parse().unwrap())?;
    /// # let listener = socket.listen(5)?;
    ///
    /// // Ask for four streams each way
    /// let client = Socket::new_v4(SocketToAssociation::OneToOne)?;
    /// client.options().set_init_params(InitParams::streams(4, 4))?;
    /// let client = client.connect(listener.local_addr()?).await?;
    /// let status = client.status()?;
    /// assert_eq!(status.state, ConnState::Established);
    /// assert_eq!(status.outstreams, 4);
    /// # Ok(())
    /// # }
    /// ```
    pub fn status(&self) -> std::io::Result<ConnStatus> {
        sys::sctp_get_status_internal(self.as_fd(), 0)
    }

    /// Returns the state of each path to the peer. There is one path for each address of the peer.
    ///
    /// # Errors
    ///
    /// `InvalidInput`: the association has ended.
    pub fn paths(&self) -> std::io::Result<Vec<PeerAddress>> {
        self.peer_addrs()?
            .into_iter()
            .map(|address| self.options().peer_address_info(0, address))
            .collect()
    }

    /// Receives the next message or notification.
    ///
    /// `None` means that the association was shut down. After the end of the association, every call
    /// returns `None` or the same error.
    ///
    /// A message is always whole. If you drop the future, no message is lost. Several tasks can call
    /// this at the same time.
    ///
    /// # Errors
    ///
    /// - `InvalidData`: a message was longer than
    ///   [`max_message_size`][SocketOptions::max_message_size], and was discarded. The next call
    ///   returns the next message.
    /// - `ConnectionReset`: the peer aborted the association.
    /// - `ConnectionAborted`: Linux aborted the association, because the peer broke the protocol.
    /// - `TimedOut`: the peer no longer answers.
    ///
    /// # Examples
    ///
    /// ```
    /// # use oxirush_sctp::{Socket, SocketToAssociation};
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() -> std::io::Result<()> {
    /// # let socket = Socket::new_v4(SocketToAssociation::OneToOne)?;
    /// # socket.bind("127.0.0.1:0".parse().unwrap())?;
    /// # let listener = socket.listen(5)?;
    /// # let client = Socket::new_v4(SocketToAssociation::OneToOne)?;
    /// # let client = client.connect(listener.local_addr()?).await?;
    /// # let (server, _) = listener.accept().await?;
    /// use oxirush_sctp::{NotificationOrData, SendOptions};
    ///
    /// // The client sends one message and closes the association
    /// client.send(b"ping", SendOptions::new().stream(1).ppid(60)).await?;
    /// drop(client);
    /// let mut messages = Vec::new();
    /// while let Some(received) = server.recv().await? {
    ///     if let NotificationOrData::Data(message) = received {
    ///         messages.push((message.stream, message.ppid, message.payload));
    ///     }
    /// }
    /// assert_eq!(messages, [(1, 60, b"ping".to_vec())]);
    /// # Ok(())
    /// # }
    /// ```
    pub async fn recv(&self) -> std::io::Result<Option<NotificationOrData>> {
        self.core.recv().await
    }

    /// Polls for the next message or notification, as [`recv`][Self::recv] waits for it.
    ///
    /// Only the task of the last call is woken.
    pub fn poll_recv(
        &self,
        cx: &mut Context<'_>,
    ) -> Poll<std::io::Result<Option<NotificationOrData>>> {
        self.core.poll_recv(cx)
    }

    /// Polls to send a message, as [`send`][Self::send] sends it.
    ///
    /// Only the task of the last call is woken.
    pub fn poll_send(
        &self,
        cx: &mut Context<'_>,
        payload: &[u8],
        options: SendOptions,
    ) -> Poll<std::io::Result<()>> {
        self.core.poll_send(cx, None, 0, payload, options)
    }

    /// Sends a message.
    ///
    /// It waits while the send buffer is full. If you drop the future before it completes, nothing is
    /// sent. Several tasks can call this at the same time.
    ///
    /// Small messages can wait 200 ms for an acknowledgement. Call
    /// [`set_nodelay(true)`][SocketOptions::set_nodelay] to send them at once.
    ///
    /// # Errors
    ///
    /// - `InvalidInput`: the payload is empty, the association does not have the stream, or the message
    ///   is longer than the send buffer.
    /// - `BrokenPipe`: the association was shut down.
    /// - `ConnectionReset`: the peer aborted the association.
    /// - `ConnectionAborted`: Linux aborted the association, because the peer broke the protocol.
    /// - `TimedOut`: the peer no longer answers.
    /// - `OutOfMemory`: Linux has no memory for the message now. A later call can succeed.
    ///
    /// # Examples
    ///
    /// ```
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// use oxirush_sctp::{InitParams, SendOptions, Socket, SocketToAssociation};
    ///
    /// let socket = Socket::new_v4(SocketToAssociation::OneToOne)?;
    /// socket.bind("127.0.0.1:0".parse()?)?;
    /// let listener = socket.listen(5)?;
    /// let gnb = Socket::new_v4(SocketToAssociation::OneToOne)?;
    /// gnb.options().set_init_params(InitParams::streams(2, 2))?;
    /// let gnb = gnb.connect(listener.local_addr()?).await?;
    ///
    /// // Send on stream 1. 60 is the payload protocol identifier of NGAP
    /// gnb.send(b"a message of a UE", SendOptions::new().stream(1).ppid(60)).await?;
    ///
    /// // The association has the streams 0 and 1 only
    /// let refused = gnb.send(b"a message", SendOptions::new().stream(2)).await;
    /// let kind = refused.err().map(|error| error.kind());
    /// assert_eq!(kind, Some(std::io::ErrorKind::InvalidInput));
    /// # Ok(())
    /// # }
    /// ```
    pub async fn send(&self, payload: &[u8], options: SendOptions) -> std::io::Result<()> {
        self.core.send(None, 0, payload, options).await
    }

    /// Sends several messages, and returns how many were sent.
    ///
    /// It waits until it can send the first message. It then sends as many as the send buffer takes.
    /// Call it again with the rest.
    ///
    /// This is faster than [`send`][Self::send] for many small messages: the kernel puts several of
    /// them in one packet.
    ///
    /// # Errors
    ///
    /// The errors of [`send`][Self::send], if the first message cannot be sent. An empty payload
    /// anywhere in `messages` is an error too, and nothing is sent.
    ///
    /// # Examples
    ///
    /// ```
    /// # use oxirush_sctp::{Socket, SocketToAssociation};
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() -> std::io::Result<()> {
    /// # let socket = Socket::new_v4(SocketToAssociation::OneToOne)?;
    /// # socket.bind("127.0.0.1:0".parse().unwrap())?;
    /// # let listener = socket.listen(5)?;
    /// # let client = Socket::new_v4(SocketToAssociation::OneToOne)?;
    /// # let client = client.connect(listener.local_addr()?).await?;
    /// # let (server, _) = listener.accept().await?;
    /// use oxirush_sctp::SendOptions;
    ///
    /// // Send three messages. A call can send a part of them only
    /// let ngap = SendOptions::new().ppid(60);
    /// let messages = [(&b"one"[..], ngap), (b"two", ngap), (b"three", ngap)];
    /// let mut sent = 0;
    /// while sent < messages.len() {
    ///     sent += client.send_many(&messages[sent..]).await?;
    /// }
    /// let mut received = Vec::new();
    /// while received.len() < 3 {
    ///     server.recv_many(&mut received, 64).await?;
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub async fn send_many(&self, messages: &[(&[u8], SendOptions)]) -> std::io::Result<usize> {
        self.core.send_many(messages).await
    }

    /// Receives up to `limit` messages and notifications, and returns how many.
    ///
    /// It waits for the first one, and appends them to `out`. The number is 0 if the association was
    /// shut down, or if `limit` is 0.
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
        self.core.recv_many(out, limit).await
    }

    /// Closes the association without losing a message.
    ///
    /// It waits until every message has arrived at the host of the peer, for `timeout` at most. The peer
    /// may not have read them yet, and loses them without an error here if it closes its socket first.
    ///
    /// It returns the messages of the peer that you had not read. A message longer than
    /// [`max_message_size`][crate::SocketOptions::set_max_message_size] is left out.
    ///
    /// # Errors
    ///
    /// After an error, the peer may not have received everything, and the messages that you had not
    /// read are lost.
    ///
    /// - `TimedOut`: the association did not end within `timeout`, or the peer no longer answers.
    /// - `ConnectionReset`: the peer aborted the association, or started again while this waited.
    /// - `ConnectionAborted`: Linux aborted the association, because the peer broke the protocol.
    ///
    /// # Panics
    ///
    /// Panics if the time driver of the Tokio runtime is not enabled.
    ///
    /// # Examples
    ///
    /// ```
    /// # use oxirush_sctp::{Socket, SocketToAssociation};
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() -> std::io::Result<()> {
    /// # let socket = Socket::new_v4(SocketToAssociation::OneToOne)?;
    /// # socket.bind("127.0.0.1:0".parse().unwrap())?;
    /// # let listener = socket.listen(5)?;
    /// # let client = Socket::new_v4(SocketToAssociation::OneToOne)?;
    /// # let client = client.connect(listener.local_addr()?).await?;
    /// # let (server, _) = listener.accept().await?;
    /// use oxirush_sctp::SendOptions;
    /// use std::time::Duration;
    ///
    /// // The message that the client has not read yet is not lost
    /// server.send(b"bye", SendOptions::new()).await?;
    /// let last = client.close(Duration::from_secs(1)).await?;
    /// assert_eq!(last.len(), 1);
    /// # Ok(())
    /// # }
    /// ```
    pub async fn close(self, timeout: std::time::Duration) -> std::io::Result<Vec<ReceivedData>> {
        let mut unread = self.core.unread();
        self.core.closes();
        // It fails for an association that has ended: `recv_many` says how
        let _ = self.core.shutdown(std::net::Shutdown::Write);
        let closed = tokio::time::timeout(timeout, async {
            loop {
                match self.core.recv_many(&mut unread, usize::MAX).await {
                    // The peer has sent everything, but may not have received everything
                    Ok(0) => return self.core.wait_until_gone().await,
                    Ok(_) => {}
                    // A message over the limit, which was discarded
                    Err(error) if error.kind() == std::io::ErrorKind::InvalidData => {}
                    Err(error) => return Err(error),
                }
            }
        })
        .await;
        match closed {
            Ok(result) => result.map(|()| {
                let data = |one| match one {
                    NotificationOrData::Data(message) => Some(message),
                    NotificationOrData::Notification(_) => None,
                };
                unread.into_iter().filter_map(data).collect()
            }),
            Err(_) => Err(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "the association did not end within the timeout",
            )),
        }
    }

    /// Aborts the association. Messages that were not delivered are lost.
    ///
    /// The peer gets `reason` only if the socket comes from
    /// [`peeloff`][crate::OneToManyEndpoint::peeloff]. Linux cannot send a reason on another socket.
    pub fn abort(self, reason: &[u8]) -> std::io::Result<()> {
        let info = SndInfoWire::control(crate::consts::SCTP_ABORT, 0);
        match sys::sctp_sendmsg_once(self.as_fd(), None, reason, info) {
            Err(error) if error.raw_os_error() == Some(libc::EINVAL) => {
                // Closing a socket with a linger of zero aborts its association
                self.options().set_linger(Some(std::time::Duration::ZERO))
            }
            result => result,
        }
    }

    pub(crate) fn from_core(core: SocketCore) -> Self {
        Self { core }
    }
}

/// Keep the descriptor nonblocking.
impl AsRawFd for ConnectedSocket {
    fn as_raw_fd(&self) -> RawFd {
        self.core.as_raw_fd()
    }
}
impl AsFd for ConnectedSocket {
    fn as_fd(&self) -> BorrowedFd<'_> {
        self.core.as_fd()
    }
}
