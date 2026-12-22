//! The values that the sockets take and return.

/// Octets as `Debug` prints them: their number, then each in hexadecimal.
pub(crate) struct Octets<'a>(pub(crate) &'a [u8]);

impl std::fmt::Debug for Octets<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} octets", self.0.len())?;
        if !self.0.is_empty() {
            f.write_str(" ")?;
        }
        for octet in self.0 {
            write!(f, "{octet:02x}")?;
        }
        Ok(())
    }
}

/// The ID of an association of a socket.
pub type AssociationId = i32;

/// What `bindx` does with the addresses.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum BindxFlags {
    /// Adds the addresses.
    Add,

    /// Removes the addresses.
    Remove,
}

/// How many associations a socket has.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum SocketToAssociation {
    /// One association for each socket, as with TCP.
    OneToOne,

    /// Many associations on one socket, as with UDP.
    OneToMany,
}

/// What `recv` returns: a message or a notification.
///
/// # Examples
///
/// ```
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
/// use oxirush_sctp::{Event, Notification, NotificationOrData, SendOptions, Socket};
/// use oxirush_sctp::SocketToAssociation;
///
/// // Subscribe to the changes of the association
/// let socket = Socket::new_v4(SocketToAssociation::OneToOne)?;
/// socket.bind("127.0.0.1:0".parse()?)?;
/// socket.options().subscribe_events(&[Event::Association])?;
/// let listener = socket.listen(5)?;
///
/// let peer = Socket::new_v4(SocketToAssociation::OneToOne)?;
/// let peer = peer.connect(listener.local_addr()?).await?;
/// peer.send(b"hello", SendOptions::new()).await?;
/// let (association, _) = listener.accept().await?;
///
/// // The first item says that the association is up. The second is the message
/// for _ in 0..2 {
///     match association.recv().await? {
///         Some(NotificationOrData::Notification(Notification::AssociationChange(change))) => {
///             println!("{:?}", change.state)
///         }
///         Some(NotificationOrData::Data(message)) => println!("{} octets", message.payload.len()),
///         other => println!("{other:?}"),
///     }
/// }
/// # Ok(())
/// # }
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NotificationOrData {
    /// A notification of the kernel. You only get those that you subscribed to.
    Notification(Notification),

    /// A message of the peer.
    Data(ReceivedData),
}

/// A message that was received.
///
/// # Examples
///
/// ```
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
/// use oxirush_sctp::{NotificationOrData, SendOptions, Socket, SocketToAssociation};
///
/// let socket = Socket::new_v4(SocketToAssociation::OneToOne)?;
/// socket.bind("127.0.0.1:0".parse()?)?;
/// let listener = socket.listen(5)?;
/// let peer = Socket::new_v4(SocketToAssociation::OneToOne)?;
/// let peer = peer.connect(listener.local_addr()?).await?;
/// let (association, _) = listener.accept().await?;
///
/// // 60 is the payload protocol identifier of NGAP
/// peer.send(b"NG SETUP REQUEST", SendOptions::new().stream(0).ppid(60)).await?;
/// if let Some(NotificationOrData::Data(message)) = association.recv().await? {
///     assert_eq!(message.payload, b"NG SETUP REQUEST");
///     assert_eq!((message.stream, message.ppid, message.unordered), (0, 60, false));
/// }
/// # Ok(())
/// # }
/// ```
#[derive(Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct ReceivedData {
    /// The content of the message.
    pub payload: Vec<u8>,

    /// The stream of the message.
    pub stream: u16,

    /// The payload protocol identifier of the message. For example, 60 is NGAP.
    pub ppid: u32,

    /// The association of the message. Pass it to
    /// [`OneToManyEndpoint::send`][crate::OneToManyEndpoint::send] to answer.
    pub assoc_id: AssociationId,

    /// Whether the message was sent unordered. See [`SendOptions::unordered`].
    pub unordered: bool,

    /// The address of the peer that the message came from, if the kernel gives it.
    pub from: Option<std::net::SocketAddr>,
}

impl std::fmt::Debug for ReceivedData {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReceivedData")
            .field("payload", &Octets(&self.payload))
            .field("stream", &self.stream)
            .field("ppid", &self.ppid)
            .field("assoc_id", &self.assoc_id)
            .field("unordered", &self.unordered)
            .field("from", &self.from)
            .finish()
    }
}

/// How to send a message: its stream, its payload protocol identifier and its order.
///
/// The default is stream 0, identifier 0, in order.
///
/// # Examples
///
/// ```
/// use oxirush_sctp::SendOptions;
///
/// // Stream 1, and the payload protocol identifier 60, which is NGAP
/// let options = SendOptions::new().stream(1).ppid(60);
/// assert_eq!(options, SendOptions::default().ppid(60).stream(1));
/// ```
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct SendOptions {
    pub(crate) stream_id: u16,
    ppid: u32,
    unordered: bool,
    context: u32,
}

impl SendOptions {
    /// Creates the default options.
    pub const fn new() -> Self {
        Self {
            stream_id: 0,
            ppid: 0,
            unordered: false,
            context: 0,
        }
    }

    /// Sets the stream.
    ///
    /// The streams are numbered from 0. [`ConnStatus::outstreams`] is their number.
    #[must_use]
    pub const fn stream(mut self, stream_id: u16) -> Self {
        self.stream_id = stream_id;
        self
    }

    /// Sets the payload protocol identifier. For example, 60 is NGAP and 18 is S1AP.
    #[must_use]
    pub const fn ppid(mut self, ppid: u32) -> Self {
        self.ppid = ppid;
        self
    }

    /// Lets the message arrive before earlier messages of its stream.
    #[must_use]
    pub const fn unordered(mut self, unordered: bool) -> Self {
        self.unordered = unordered;
        self
    }

    /// Sets a number of your choice, which comes back in [`SendFailure::context`] if the message is not
    /// delivered.
    #[must_use]
    pub const fn context(mut self, context: u32) -> Self {
        self.context = context;
        self
    }
}

/// The heartbeat and the retransmission limit of a path to the peer.
///
/// [`peer_address_params`][crate::SocketOptions::peer_address_params] and
/// [`set_peer_address_params`][crate::SocketOptions::set_peer_address_params] use it.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct PeerAddressParams {
    /// The ID of the association. 0 means the defaults for new associations. A one-to-one socket
    /// ignores it.
    pub assoc_id: AssociationId,

    /// The address of the peer. An unspecified address, such as `0.0.0.0`, means every path.
    pub address: std::net::SocketAddr,

    /// Whether heartbeats are sent.
    pub heartbeat_enabled: bool,

    /// The time between two heartbeats. It is set only if `heartbeat_enabled` is true.
    pub heartbeat_interval: std::time::Duration,

    /// The number of retransmissions after which the path is unreachable. When you set it, 0 leaves the
    /// current value.
    pub path_max_retrans: u16,
}

impl PeerAddressParams {
    /// Creates settings with a heartbeat every 30 seconds and an unchanged retransmission limit.
    pub fn new(assoc_id: AssociationId, address: std::net::SocketAddr) -> Self {
        Self {
            assoc_id,
            address,
            heartbeat_enabled: true,
            heartbeat_interval: std::time::Duration::from_secs(30),
            path_max_retrans: 0,
        }
    }
}

/// The number of streams that a new association asks for, and how many times a connection is tried.
///
/// When you set them, 0 leaves the current value.
///
/// # Examples
///
/// ```
/// use oxirush_sctp::InitParams;
///
/// // Four streams each way
/// let init = InitParams::streams(4, 4);
/// assert_eq!(init, InitParams { outbound_streams: 4, inbound_streams: 4, ..Default::default() });
/// ```
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct InitParams {
    /// The number of streams to send on. Linux asks for 10 by default.
    pub outbound_streams: u16,

    /// The maximum number of streams that the peer can send on.
    pub inbound_streams: u16,

    /// How many times the connection request (INIT) is sent again. Linux does it 8 times by default.
    pub max_attempts: u16,

    /// The maximum time between two connection requests, in milliseconds. The first wait is
    /// [`RtoInfo::initial`], 3 seconds by default.
    pub max_init_timeout: u16,
}

impl InitParams {
    /// Sets the numbers of streams, and leaves the other values.
    pub const fn streams(outbound: u16, inbound: u16) -> Self {
        Self {
            outbound_streams: outbound,
            inbound_streams: inbound,
            max_attempts: 0,
            max_init_timeout: 0,
        }
    }
}

/// The retransmission timeouts of an association, in milliseconds.
///
/// When you set them, 0 leaves the current value.
///
/// # Examples
///
/// ```
/// use oxirush_sctp::RtoInfo;
///
/// // 200 ms at first, then between 100 ms and 1 s
/// let rto = RtoInfo::new(200, 1000, 100);
/// assert_eq!((rto.assoc_id, rto.initial, rto.max, rto.min), (0, 200, 1000, 100));
/// ```
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct RtoInfo {
    /// The ID of the association. 0 means the defaults for new associations. A one-to-one socket
    /// ignores it.
    pub assoc_id: AssociationId,

    /// The timeout before a round trip is measured.
    pub initial: u32,

    /// The maximum timeout.
    pub max: u32,

    /// The minimum timeout.
    pub min: u32,
}

impl RtoInfo {
    /// Creates timeouts, in milliseconds, with an association ID of 0.
    pub fn new(initial: u32, max: u32, min: u32) -> Self {
        Self {
            assoc_id: 0,
            initial,
            max,
            min,
        }
    }
}

/// The parameters of an association.
///
/// When you set them, 0 leaves the current value.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct AssociationParams {
    /// The ID of the association. 0 means the defaults for new associations. A one-to-one socket
    /// ignores it.
    pub assoc_id: AssociationId,

    /// The number of retransmissions, over all paths, after which the association is lost.
    pub max_retransmissions: u16,

    /// The number of addresses of the peer. Read only.
    pub peer_addresses: u16,

    /// The receive window of the peer, in octets. Read only.
    pub peer_rwnd: u32,

    /// The receive window of this side, in octets. Read only.
    pub local_rwnd: u32,

    /// The lifetime of the cookie that this side sends, in milliseconds.
    pub cookie_life: u32,
}

/// The statistics of an association, since it started.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct AssociationStats {
    /// The ID of the association.
    pub assoc_id: AssociationId,
    /// The highest retransmission timeout since the last call, in milliseconds.
    pub max_rto: u64,
    /// The number of chunks that were retransmitted.
    pub rtx_chunks: u64,
    /// The number of gap acknowledgement blocks received. They are a sign of loss or reordering.
    pub gap_count: u64,
    /// The number of data chunks dropped because their number was too far ahead.
    pub out_of_sequence_tsns: u64,
    /// The number of duplicate data chunks received.
    pub in_dup_chunks: u64,
    /// The number of packets sent.
    pub out_packets: u64,
    /// The number of packets received.
    pub in_packets: u64,
    /// The number of acknowledgements (SACK) sent.
    pub out_sacks: u64,
    /// The number of acknowledgements (SACK) received.
    pub in_sacks: u64,
}

/// How long an acknowledgement can wait.
///
/// When you set the values, 0 leaves the current value.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct SackInfo {
    /// The ID of the association. 0 means the defaults for new associations. A one-to-one socket
    /// ignores it.
    pub assoc_id: AssociationId,

    /// The maximum time that an acknowledgement waits, in milliseconds. It is 500 at most.
    pub delay: u32,

    /// The number of packets after which an acknowledgement is sent at once. With 1, no acknowledgement
    /// waits.
    pub frequency: u32,
}

/// An event of an association or of the socket.
///
/// Subscribe to an [`Event`] with [`subscribe_events`][crate::SocketOptions::subscribe_events].
/// `recv` then returns its notifications.
///
/// # Examples
///
/// ```
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> std::io::Result<()> {
/// # let socket = Socket::new_v4(SocketToAssociation::OneToOne)?;
/// # socket.bind("127.0.0.1:0".parse().unwrap())?;
/// # let listener = socket.listen(5)?;
/// use oxirush_sctp::{AssocChangeState, Event, Notification, NotificationOrData};
/// use oxirush_sctp::{Socket, SocketToAssociation};
///
/// // Subscribe before connecting
/// let client = Socket::new_v4(SocketToAssociation::OneToOne)?;
/// let events = [Event::Association];
/// client.options().subscribe_events(&events)?;
/// let client = client.connect(listener.local_addr()?).await?;
///
/// // The first notification says that the association is up
/// let received = client.recv().await?;
/// let Some(NotificationOrData::Notification(Notification::AssociationChange(change))) = received
/// else {
///     unreachable!()
/// };
/// assert_eq!(change.state, AssocChangeState::CommUp);
/// assert!(change.outbound_streams > 0);
/// # Ok(())
/// # }
/// ```
#[derive(Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Notification {
    /// An association started, restarted or ended. Event: [`Event::Association`].
    AssociationChange(AssociationChange),

    /// The peer shuts the association down. Event: [`Event::Shutdown`].
    Shutdown(Shutdown),

    /// A path to the peer changed state. Event: [`Event::Address`].
    PeerAddressChange(PeerAddressChange),

    /// A message, or a part of one, was not delivered. Event: [`Event::SendFailure`].
    SendFailure(SendFailure),

    /// The peer reports an error. Event: [`Event::PeerError`].
    RemoteError(RemoteError),

    /// A long message was received in part, and the rest will not come. Event:
    /// [`Event::PartialDelivery`].
    PartialDelivery(PartialDelivery),

    /// Everything was sent and acknowledged. Event: [`Event::SenderDry`].
    SenderDry {
        /// The ID of the association.
        assoc_id: AssociationId,
    },

    /// A notification that this crate does not decode.
    Unsupported {
        /// The number of its type (`sn_type`), or 0 if it is too short.
        kind: u16,

        /// The whole notification, as the kernel wrote it.
        data: Vec<u8>,
    },
}

impl std::fmt::Debug for Notification {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::AssociationChange(change) => {
                f.debug_tuple("AssociationChange").field(change).finish()
            }
            Self::Shutdown(shutdown) => f.debug_tuple("Shutdown").field(shutdown).finish(),
            Self::PeerAddressChange(change) => {
                f.debug_tuple("PeerAddressChange").field(change).finish()
            }
            Self::SendFailure(failure) => f.debug_tuple("SendFailure").field(failure).finish(),
            Self::RemoteError(error) => f.debug_tuple("RemoteError").field(error).finish(),
            Self::PartialDelivery(delivery) => {
                f.debug_tuple("PartialDelivery").field(delivery).finish()
            }
            Self::SenderDry { assoc_id } => f
                .debug_struct("SenderDry")
                .field("assoc_id", assoc_id)
                .finish(),
            Self::Unsupported { kind, data } => f
                .debug_struct("Unsupported")
                .field("kind", kind)
                .field("data", &Octets(data))
                .finish(),
        }
    }
}

/// The new state of a path, in a [`PeerAddressChange`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum PeerAddressState {
    /// The path works.
    Available,

    /// The path does not work: the retransmission limit was reached.
    Unreachable,

    /// The address was removed from the association.
    Removed,

    /// The address was added to the association.
    Added,

    /// The address is now the primary one.
    MadePrimary,

    /// The peer answered at this address for the first time.
    Confirmed,

    /// The path may have failed. Linux reports it from 5.5 on, and only if the kernel setting
    /// `net.sctp.pf_expose` is 2. The default is 0.
    PotentiallyFailed,

    /// A state that this crate does not know, with its number in the kernel.
    Unknown(i32),
}

impl PeerAddressState {
    pub(crate) fn from_i32(state: i32) -> Self {
        match state {
            0 => Self::Available,
            1 => Self::Unreachable,
            2 => Self::Removed,
            3 => Self::Added,
            4 => Self::MadePrimary,
            5 => Self::Confirmed,
            6 => Self::PotentiallyFailed,
            value => Self::Unknown(value),
        }
    }
}

/// A path to the peer changed state.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct PeerAddressChange {
    /// The flags of the notification.
    pub flags: u16,

    /// The address of the peer.
    pub address: std::net::SocketAddr,

    /// The new state of the path.
    pub state: PeerAddressState,

    /// The number of the reason in the kernel (`spc_error`). Read [`state`][Self::state] to know what
    /// changed.
    pub error: i32,

    /// The ID of the association.
    pub assoc_id: AssociationId,
}

/// A message, or a part of a long one, that was not delivered.
///
/// A long message is sent in several chunks. Each chunk that was not delivered has its own
/// notification.
#[derive(Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct SendFailure {
    /// Whether the message was sent. If it is `false`, the peer has not received the message. If it is
    /// `true`, the peer may have received it.
    pub sent: bool,

    /// The SCTP error cause, or 0 if Linux gives none. For example, 12 means that the application of
    /// the peer aborted the association.
    pub cause: u16,

    /// The stream of the message.
    pub stream: u16,

    /// The payload protocol identifier of the message.
    pub ppid: u32,

    /// The number that you set with [`SendOptions::context`].
    pub context: u32,

    /// The ID of the association. It can be 0 if the association never started.
    pub assoc_id: AssociationId,

    /// The content of the message, or of its part.
    pub payload: Vec<u8>,
}

impl std::fmt::Debug for SendFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SendFailure")
            .field("sent", &self.sent)
            .field("cause", &self.cause)
            .field("stream", &self.stream)
            .field("ppid", &self.ppid)
            .field("context", &self.context)
            .field("assoc_id", &self.assoc_id)
            .field("payload", &Octets(&self.payload))
            .finish()
    }
}

/// An error that the peer reports.
#[derive(Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct RemoteError {
    /// The SCTP error cause ([RFC 9260, section
    /// 3.3.10](https://www.rfc-editor.org/rfc/rfc9260.html#section-3.3.10)).
    pub cause: u16,

    /// The ID of the association.
    pub assoc_id: AssociationId,

    /// The content of the error cause, without its code and its length. It can end with up to 3 octets
    /// of padding.
    pub data: Vec<u8>,
}

impl std::fmt::Debug for RemoteError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RemoteError")
            .field("cause", &self.cause)
            .field("assoc_id", &self.assoc_id)
            .field("data", &Octets(&self.data))
            .finish()
    }
}

/// A long message was received in part, and the rest will not come.
///
/// `recv` discards the part that was received.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct PartialDelivery {
    /// What happened. Linux only uses 0, which means that the delivery was aborted.
    pub indication: u32,

    /// The ID of the association.
    pub assoc_id: AssociationId,

    /// The stream of the message. Linux gives 0, unless message interleaving is on.
    pub stream: u32,

    /// The stream sequence number of the message. Linux gives 0, unless message interleaving is on.
    pub sequence: u32,
}

/// An association started, restarted or ended.
#[derive(Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct AssociationChange {
    /// What happened.
    pub state: AssocChangeState,

    /// The SCTP error cause if the association was lost, or 0. For example, 12 means that the
    /// application of the peer aborted it. After 0, an endpoint cannot tell a peer that no longer
    /// answers from one that aborted without a cause.
    pub cause: u16,

    /// The number of streams that this side can send on.
    pub outbound_streams: u16,

    /// The number of streams that the peer can send on.
    pub inbound_streams: u16,

    /// The ID of the association.
    pub assoc_id: AssociationId,

    /// The error causes of the peer, if it aborted the association. Each has a header of 4 octets: its
    /// code and its length.
    pub info: Vec<u8>,
}

impl std::fmt::Debug for AssociationChange {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AssociationChange")
            .field("state", &self.state)
            .field("cause", &self.cause)
            .field("outbound_streams", &self.outbound_streams)
            .field("inbound_streams", &self.inbound_streams)
            .field("assoc_id", &self.assoc_id)
            .field("info", &Octets(&self.info))
            .finish()
    }
}

/// The peer shuts the association down.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Shutdown {
    /// The ID of the association.
    pub assoc_id: AssociationId,
}

/// An event to subscribe to, with [`subscribe_events`][crate::SocketOptions::subscribe_events].
#[repr(u16)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Event {
    /// An association started, restarted or ended: [`Notification::AssociationChange`].
    Association = 0x8001,

    /// A path to the peer changed state: [`Notification::PeerAddressChange`].
    Address = 0x8002,

    /// The peer reports an error: [`Notification::RemoteError`].
    PeerError = 0x8004,

    /// The peer shuts the association down: [`Notification::Shutdown`].
    Shutdown = 0x8005,

    /// The rest of a long message will not come: [`Notification::PartialDelivery`].
    PartialDelivery = 0x8006,

    /// Everything was sent and acknowledged: [`Notification::SenderDry`].
    SenderDry = 0x8009,

    /// A message, or a part of one, was not delivered: [`Notification::SendFailure`]. It needs Linux
    /// 5.5.
    SendFailure = 0x800d,
}

/// What happened to an association, in an [`AssociationChange`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum AssocChangeState {
    /// The association is up.
    CommUp,

    /// The association was lost: the peer aborted it, or no longer answers.
    CommLost,

    /// The peer started the association again.
    Restart,

    /// The association was shut down.
    ShutdownComplete,

    /// The association could not start.
    CannotStartAssoc,

    /// A state that this crate does not know, with its number in the kernel.
    Unknown(u16),
}

impl AssocChangeState {
    pub(crate) fn from_u16(val: u16) -> Self {
        match val {
            0 => AssocChangeState::CommUp,
            1 => AssocChangeState::CommLost,
            2 => AssocChangeState::Restart,
            3 => AssocChangeState::ShutdownComplete,
            4 => AssocChangeState::CannotStartAssoc,
            value => AssocChangeState::Unknown(value),
        }
    }
}

/// The state of an association, in a [`ConnStatus`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum ConnState {
    /// There is no association.
    #[default]
    Empty,

    /// The association is closed.
    Closed,

    /// The connection request (INIT) was sent.
    CookieWait,

    /// The second connection message (COOKIE ECHO) was sent.
    CookieEchoed,

    /// The association is up.
    Established,

    /// This side shuts down, and waits until the peer has received everything.
    ShutdownPending,

    /// This side has sent SHUTDOWN.
    ShutdownSent,

    /// The peer has sent SHUTDOWN.
    ShutdownReceived,

    /// This side has answered the SHUTDOWN of the peer.
    ShutdownAckSent,

    /// A state that this crate does not know, with its number in the kernel.
    Unknown(i32),
}

impl ConnState {
    fn from_i32(val: i32) -> Self {
        match val {
            0 => Self::Empty,
            1 => Self::Closed,
            2 => Self::CookieWait,
            3 => Self::CookieEchoed,
            4 => Self::Established,
            5 => Self::ShutdownPending,
            6 => Self::ShutdownSent,
            7 => Self::ShutdownReceived,
            8 => Self::ShutdownAckSent,
            value => Self::Unknown(value),
        }
    }
}

/// The state of a path to the peer, in a [`PeerAddress`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum PathState {
    /// The path does not work: the retransmission limit was reached.
    Inactive,

    /// The path may have failed. Linux prefers another one.
    PotentiallyFailed,

    /// The path works.
    Active,

    /// The peer has not answered at this address yet. No data is sent there.
    Unconfirmed,

    /// A state that this crate does not know, with its number in the kernel.
    Unknown(i32),
}

impl PathState {
    pub(crate) fn from_i32(state: i32) -> Self {
        match state {
            0 => Self::Inactive,
            1 => Self::PotentiallyFailed,
            2 => Self::Active,
            3 => Self::Unconfirmed,
            value => Self::Unknown(value),
        }
    }
}

/// A path to the peer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct PeerAddress {
    /// The ID of the association.
    pub assoc_id: AssociationId,

    /// The address of the peer.
    pub address: std::net::SocketAddr,

    /// The state of the path.
    pub state: PathState,

    /// The congestion window, in octets.
    pub cwnd: u32,

    /// The smoothed round-trip time, in milliseconds.
    pub srtt: u32,

    /// The retransmission timeout, in milliseconds.
    pub rto: u32,

    /// The path MTU, in octets.
    pub mtu: u32,
}

/// The status of an association.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct ConnStatus {
    /// The ID of the association.
    pub assoc_id: AssociationId,

    /// The state of the association.
    pub state: ConnState,

    /// The receive window of the peer, in octets.
    pub rwnd: u32,

    /// The number of data chunks sent and not yet acknowledged.
    pub unacked_data: u16,

    /// The number of data chunks that have not arrived, although a later one has.
    pub pending_data: u16,

    /// The number of streams that the peer can send on.
    pub instreams: u16,

    /// The number of streams that this side can send on. They are numbered from 0.
    pub outstreams: u16,

    /// The size above which a message is sent in several chunks, in octets.
    pub fragmentation_pt: u32,

    /// The primary path to the peer.
    pub peer_primary: PeerAddress,
}

pub(crate) mod internal;

#[cfg(test)]
mod tests {
    use super::*;

    /// Octets are printed as their number and in hexadecimal, as in the other crates of the
    /// family, where they were a list of numbers in decimal.
    #[test]
    fn debug_prints_octets_in_hexadecimal() {
        let message = ReceivedData {
            payload: b"\x00\x15ping".to_vec(),
            stream: 1,
            ppid: 60,
            assoc_id: 7,
            unordered: false,
            from: None,
        };
        assert_eq!(
            format!("{message:?}"),
            "ReceivedData { payload: 6 octets 001570696e67, stream: 1, ppid: 60, assoc_id: 7, \
             unordered: false, from: None }"
        );
        let unsupported = Notification::Unsupported {
            kind: 0x8010,
            data: vec![0x10, 0x80],
        };
        assert_eq!(
            format!("{unsupported:?}"),
            "Unsupported { kind: 32784, data: 2 octets 1080 }"
        );
    }

    /// A failed send, an error of the peer and a change of an association print their
    /// fields, with their octets in hexadecimal.
    #[test]
    fn debug_prints_the_fields_of_notifications() {
        let failure = SendFailure {
            sent: true,
            cause: 1,
            stream: 2,
            ppid: 60,
            context: 3,
            assoc_id: 7,
            payload: vec![0xab],
        };
        assert_eq!(
            format!("{failure:?}"),
            "SendFailure { sent: true, cause: 1, stream: 2, ppid: 60, context: 3, assoc_id: 7, \
             payload: 1 octets ab }"
        );
        let remote = RemoteError {
            cause: 2,
            assoc_id: 7,
            data: Vec::new(),
        };
        assert_eq!(
            format!("{remote:?}"),
            "RemoteError { cause: 2, assoc_id: 7, data: 0 octets }"
        );
        let change = AssociationChange {
            state: AssocChangeState::CommLost,
            cause: 12,
            outbound_streams: 1,
            inbound_streams: 2,
            assoc_id: 7,
            info: vec![0x0c],
        };
        assert_eq!(
            format!("{change:?}"),
            "AssociationChange { state: CommLost, cause: 12, outbound_streams: 1, \
             inbound_streams: 2, assoc_id: 7, info: 1 octets 0c }"
        );
    }
}
