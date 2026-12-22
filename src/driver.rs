//! Background tasks that send and receive in batches.
//!
//! [`spawn`] takes a socket and starts two tasks. One sends the messages that you queue with the
//! [`Writer`]. The other receives messages, which you take from the [`Reader`].
//!
//! Use it when several tasks send many small messages. The driver sends what is queued in batches of up
//! to 64 messages, and never waits for a batch to fill.
//!
//! The messages of one association stay in order. With a [`OneToManyEndpoint`], the associations
//! take turns, and one peer that does not read stops the messages to all of them. Give each association
//! its own socket and driver to avoid this.
//!
//! # Examples
//!
//! ```
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() -> std::io::Result<()> {
//! use oxirush_sctp::driver::{self, DriverConfig};
//! use oxirush_sctp::{NotificationOrData, SendOptions, Socket, SocketToAssociation};
//! use std::time::Duration;
//!
//! let socket = Socket::new_v4(SocketToAssociation::OneToOne)?;
//! socket.bind("127.0.0.1:0".parse().unwrap())?;
//! let listener = socket.listen(1)?;
//! let client = Socket::new_v4(SocketToAssociation::OneToOne)?;
//! let client = client.connect(listener.local_addr()?).await?;
//! let (server, _) = listener.accept().await?;
//!
//! let (writer, _) = driver::spawn(client, DriverConfig::default())?;
//! let (_, mut reader) = driver::spawn(server, DriverConfig::default())?;
//! for message in [b"one", b"two"] {
//!     writer.send(message.to_vec(), SendOptions::new().ppid(60)).await?;
//! }
//! for expected in [b"one", b"two"] {
//!     match reader.recv().await {
//!         Some(Ok(NotificationOrData::Data(message))) => assert_eq!(message.payload, expected),
//!         other => panic!("{other:?}"),
//!     }
//! }
//!
//! writer.close(Duration::from_secs(5)).await?;
//! assert!(reader.recv().await.is_none());
//! # Ok(())
//! # }
//! ```
//!
//! # Overload
//!
//! If messages come faster than the socket can send them, each message waits longer in the queue.
//! The writer measures this time. The queue is overloaded when one of these is true:
//!
//! - Every message of the last 100 ms waited more than 5 ms.
//! - More than 1 % of the messages waited more than 100 ms, for five intervals of 100 ms in a row.
//!
//! A short burst is not an overload. The overload ends when the queue is empty, or after an interval of
//! 100 ms in which neither is true. [`DriverConfig`] changes these values.
//!
//! While the queue is overloaded, [`Writer::send`] fails with [`SendError::Overloaded`]. With
//! [`OnOverload::Wait`], it waits instead.
//!
//! The queue also has a maximum size, 64 MiB by default. When it is full, `send` waits, and
//! [`Writer::try_send`] fails with [`SendError::Full`].
//!
//! # Lost messages
//!
//! `send` returns when the message is queued, before it is sent. The writer drops a queued message
//! in these cases:
//!
//! - The association does not have the stream of the message.
//! - The message is longer than the send buffer of the socket.
//! - The association has ended, or the runtime of the driver.
//!
//! [`Overload::failed`] counts the dropped messages, and [`Writer::close`] fails after one.
//!
//! # Closing
//!
//! [`Writer::close`] sends what is queued, and returns when every message has arrived at the host of
//! the peer.
//!
//! The writer of an endpoint has no `close`. Call [`shutdown`][Writer::shutdown] for each association,
//! and read until [`Event::Association`][crate::Event::Association] has reported the end of each.

use crate::internal::lock;
use crate::{AssociationId, ConnectedSocket, NotificationOrData, OneToManyEndpoint, SendOptions};
use std::collections::{HashMap, VecDeque};
use std::future::poll_fn;
use std::net::Shutdown;
use std::pin::pin;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::Poll;
use std::time::{Duration, Instant};
use tokio::sync::{Notify, Semaphore, mpsc, watch};
use tokio::task::JoinHandle;

/// The sockets that [`spawn`] accepts: [`ConnectedSocket`] and [`OneToManyEndpoint`].
pub trait Batched: sealed::Sealed + Send + Sync + 'static {}

impl Batched for ConnectedSocket {}
impl Batched for OneToManyEndpoint {}

mod sealed {
    // What a driver takes of its socket: its options, which reach the socket itself, and
    // whether it has one association.
    pub trait Sealed {
        const ONE_ASSOCIATION: bool;
        fn options(&self) -> crate::SocketOptions<'_>;
    }

    impl Sealed for crate::ConnectedSocket {
        const ONE_ASSOCIATION: bool = true;
        fn options(&self) -> crate::SocketOptions<'_> {
            crate::ConnectedSocket::options(self)
        }
    }

    impl Sealed for crate::OneToManyEndpoint {
        const ONE_ASSOCIATION: bool = false;
        fn options(&self) -> crate::SocketOptions<'_> {
            crate::OneToManyEndpoint::options(self)
        }
    }
}

/// The settings of a [`Writer`] and a [`Reader`].
///
/// # Examples
///
/// ```
/// use oxirush_sctp::driver::{DriverConfig, OnOverload};
/// use std::time::Duration;
///
/// // Accept waiting times of 10 ms, and wait while the queue is overloaded
/// let mut config = DriverConfig::default();
/// config.on_overload = OnOverload::Wait;
/// config.target = Duration::from_millis(10);
/// assert_eq!(config.batch, 64);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct DriverConfig {
    /// The maximum number of messages in one system call. The default is 64, and Linux takes 1024 at
    /// most.
    pub batch: usize,
    /// The maximum number of messages that one association sends in its turn. The default is 16.
    pub per_association: usize,
    /// The queue is overloaded if every message of an interval waits longer than this. The default is 5
    /// ms.
    pub target: Duration,
    /// The length of an interval. The default is 100 ms.
    pub interval: Duration,
    /// The queue is also overloaded if more than 1 % of the messages wait longer than this, for
    /// [`ceiling_intervals`][Self::ceiling_intervals] intervals. The default is 100 ms.
    pub ceiling: Duration,
    /// The number of intervals in a row for [`ceiling`][Self::ceiling]. The default is 5.
    pub ceiling_intervals: u32,
    /// The maximum size of the queue, in octets. The default is 64 MiB.
    pub max_queued: usize,
    /// What [`Writer::send`] does while the queue is overloaded. The default is [`OnOverload::Refuse`].
    pub on_overload: OnOverload,
    /// The number of received messages that can wait in the [`Reader`]. The task stops reading the
    /// socket when there are more. The default is 1024. Each message can be as long as
    /// [`max_message_size`][crate::SocketOptions::set_max_message_size], 4 MiB by default.
    pub reader_capacity: usize,
}

impl Default for DriverConfig {
    fn default() -> Self {
        Self {
            batch: 64,
            per_association: 16,
            target: Duration::from_millis(5),
            interval: Duration::from_millis(100),
            ceiling: Duration::from_millis(100),
            ceiling_intervals: 5,
            max_queued: 64 << 20,
            on_overload: OnOverload::Refuse,
            reader_capacity: 1024,
        }
    }
}

/// What [`Writer::send`] does while the queue is overloaded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum OnOverload {
    /// Fails with [`SendError::Overloaded`].
    Refuse,
    /// Waits until the overload ends.
    Wait,
}

/// The error of [`Writer::send`] and [`Writer::try_send`].
///
/// The message was not queued. Keep a copy if you want to send it again.
#[derive(Debug)]
#[non_exhaustive]
pub enum SendError {
    /// The queue is overloaded.
    Overloaded,
    /// The queue is full. Only `try_send` returns this.
    Full,
    /// The association has ended, the socket has failed, or [`Writer::close`] was called. The value
    /// is the error of the socket, or `BrokenPipe` after `close`.
    Closed(std::io::Error),
    /// The message is empty. SCTP has no empty messages.
    Empty,
}

impl std::fmt::Display for SendError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SendError::Overloaded => f.write_str("the send queue is overloaded"),
            SendError::Full => f.write_str("the send queue is full"),
            SendError::Closed(error) => write!(f, "the writer has stopped: {error}"),
            SendError::Empty => f.write_str("invalid message: expected at least 1 octet, found 0"),
        }
    }
}

impl std::error::Error for SendError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            SendError::Closed(error) => Some(error),
            _ => None,
        }
    }
}

impl From<SendError> for std::io::Error {
    fn from(error: SendError) -> Self {
        match error {
            SendError::Closed(error) => error,
            SendError::Empty => std::io::Error::new(std::io::ErrorKind::InvalidInput, error),
            other => std::io::Error::new(std::io::ErrorKind::WouldBlock, other),
        }
    }
}

/// The state of the queue of a [`Writer`], and its counters.
///
/// [`Writer::overload`] returns it. The waiting times are those of the last interval in which
/// messages were sent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct Overload {
    /// Whether the queue is overloaded.
    pub overloaded: bool,
    /// The shortest time that a message waited.
    pub min: Duration,
    /// The median waiting time, rounded up to a power of two in microseconds.
    pub p50: Duration,
    /// The 99th percentile of the waiting times, rounded up to a power of two in microseconds.
    pub p99: Duration,
    /// The number of messages in the queue.
    pub queued: usize,
    /// The size of the queue, in octets.
    pub queued_octets: usize,
    /// The number of messages sent.
    pub sent: u64,
    /// The number of messages refused because of an overload.
    pub refused: u64,
    /// The number of octets refused because of an overload.
    pub refused_octets: u64,
    /// The number of messages that were queued and then dropped. See [Lost
    /// messages][self#lost-messages].
    pub failed: u64,
}

/// An error that several calls return.
type Reason = (std::io::ErrorKind, String);

/// How the writer's task ended, once it has.
type Ended = Option<Result<(), Reason>>;

fn error_of((kind, text): Reason) -> std::io::Error {
    std::io::Error::new(kind, text)
}

/// What the writer's task and the writers share.
struct Shared {
    config: DriverConfig,
    queue: Mutex<VecDeque<Queued>>,
    /// Woken when a message is queued, a writer closes, or the last one goes.
    queued: Notify,
    /// Octets of room in the queue.
    room: Semaphore,
    /// Woken when the overload ends.
    relieved: Notify,
    overloaded: AtomicBool,
    length: AtomicUsize,
    octets: AtomicUsize,
    sent: AtomicU64,
    refused: AtomicU64,
    refused_octets: AtomicU64,
    failed: AtomicU64,
    /// What the last complete interval had.
    window: Mutex<Window>,
    /// Why nothing more is queued: the association has ended, or a writer closes. It changes
    /// while `queue` is held.
    closed: Mutex<Option<Reason>>,
    /// The earliest deadline of the writers that close.
    deadline: watch::Sender<Option<tokio::time::Instant>>,
    writers: AtomicUsize,
}

impl Shared {
    fn new(config: DriverConfig) -> Self {
        Self {
            config,
            queue: Mutex::new(VecDeque::new()),
            queued: Notify::new(),
            room: Semaphore::new(config.max_queued.clamp(1, Semaphore::MAX_PERMITS)),
            relieved: Notify::new(),
            overloaded: AtomicBool::new(false),
            length: AtomicUsize::new(0),
            octets: AtomicUsize::new(0),
            sent: AtomicU64::new(0),
            refused: AtomicU64::new(0),
            refused_octets: AtomicU64::new(0),
            failed: AtomicU64::new(0),
            window: Mutex::new(Window::default()),
            closed: Mutex::new(None),
            deadline: watch::Sender::new(None),
            writers: AtomicUsize::new(1),
        }
    }

    // `sent` messages of `octets` sent and those `lost` have left the queue, and give their
    // room back.
    fn left(&self, sent: usize, octets: usize, lost: &[Queued]) {
        let octets = octets + lost.iter().map(|message| message.permits).sum::<usize>();
        let lost = lost.iter().filter(|one| !one.is_shutdown()).count();
        self.sent.fetch_add(sent as u64, Ordering::Relaxed);
        self.failed.fetch_add(lost as u64, Ordering::Relaxed);
        self.length.fetch_sub(sent + lost, Ordering::AcqRel);
        self.octets.fetch_sub(octets, Ordering::Relaxed);
        self.room.add_permits(octets);
    }

    // Queues `message`, unless nothing more is queued.
    fn queue(&self, message: Queued) -> Result<(), Reason> {
        let mut queue = lock(&self.queue);
        if let Some(reason) = &*lock(&self.closed) {
            return Err(reason.clone());
        }
        self.octets.fetch_add(message.permits, Ordering::Relaxed);
        if !message.is_shutdown() {
            self.length.fetch_add(1, Ordering::Release);
        }
        queue.push_back(message);
        drop(queue);
        self.queued.notify_one();
        Ok(())
    }

    // Nothing more is queued, for the first `reason`: every `send` that waits fails.
    fn close(&self, reason: Reason) {
        let queue = lock(&self.queue);
        lock(&self.closed).get_or_insert(reason);
        drop(queue);
        self.room.close();
        self.relieved.notify_waiters();
        self.queued.notify_one();
    }

    // Returns at the deadline of the writers that close.
    async fn at_deadline(&self) {
        let mut changes = self.deadline.subscribe();
        loop {
            let deadline = *changes.borrow_and_update();
            // The sender is not dropped before `self`
            let changed = changes.changed();
            match deadline {
                Some(deadline) => {
                    if tokio::time::timeout_at(deadline, changed).await.is_err() {
                        return;
                    }
                }
                None => {
                    let _ = changed.await;
                }
            }
        }
    }
}

struct Queued {
    /// 0 on a connected socket.
    assoc_id: AssociationId,
    /// Empty for the shutdown of an association of an endpoint: SCTP has no empty messages.
    payload: Vec<u8>,
    options: SendOptions,
    since: Instant,
    /// The octets of room that it takes in the queue.
    permits: usize,
}

impl Queued {
    fn is_shutdown(&self) -> bool {
        self.payload.is_empty()
    }
}

#[derive(Default, Clone, Copy)]
struct Window {
    min: Duration,
    p50: Duration,
    p99: Duration,
}

/// Queues messages for a socket.
///
/// [`spawn`] returns it. Clone it to send from several tasks. When you drop the last clone, the
/// messages in the queue are still sent.
pub struct Writer<S> {
    shared: Arc<Shared>,
    ended: watch::Receiver<Ended>,
    socket: Arc<S>,
}

impl<S> Clone for Writer<S> {
    fn clone(&self) -> Self {
        self.shared.writers.fetch_add(1, Ordering::AcqRel);
        Self {
            shared: self.shared.clone(),
            ended: self.ended.clone(),
            socket: self.socket.clone(),
        }
    }
}

impl<S> Drop for Writer<S> {
    fn drop(&mut self) {
        if self.shared.writers.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.shared.queued.notify_one();
        }
    }
}

impl<S> std::fmt::Debug for Writer<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Writer")
            .field("overload", &self.overload())
            .finish()
    }
}

impl Writer<ConnectedSocket> {
    /// Queues a message.
    ///
    /// It waits while the queue is full. The message is not sent yet when this returns.
    ///
    /// # Errors
    ///
    /// - [`SendError::Overloaded`]: the queue is overloaded, unless you chose [`OnOverload::Wait`].
    /// - [`SendError::Empty`]: the payload is empty.
    /// - [`SendError::Closed`]: the association has ended, or a clone of the writer was closed.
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
    /// use oxirush_sctp::driver::{self, DriverConfig, SendError};
    /// use oxirush_sctp::SendOptions;
    ///
    /// // Clone the writer for a second task
    /// let (writer, _) = driver::spawn(client, DriverConfig::default())?;
    /// let (_, _reader) = driver::spawn(server, DriverConfig::default())?;
    /// let other = writer.clone();
    /// tokio::spawn(async move { other.send(vec![1], SendOptions::new()).await });
    /// writer.send(vec![2], SendOptions::new().stream(1)).await?;
    ///
    /// // An empty message is an error
    /// let empty = writer.send(Vec::new(), SendOptions::new()).await;
    /// assert!(matches!(empty, Err(SendError::Empty)));
    /// # Ok(())
    /// # }
    /// ```
    pub async fn send(&self, payload: Vec<u8>, options: SendOptions) -> Result<(), SendError> {
        self.queue(0, payload, options).await
    }

    /// Queues a message without waiting.
    ///
    /// # Errors
    ///
    /// - [`SendError::Full`]: the queue is full.
    /// - [`SendError::Overloaded`]: the queue is overloaded, also with [`OnOverload::Wait`].
    /// - [`SendError::Empty`]: the payload is empty.
    /// - [`SendError::Closed`]: the association has ended, or a clone of the writer was closed.
    pub fn try_send(&self, payload: Vec<u8>, options: SendOptions) -> Result<(), SendError> {
        self.try_queue(0, payload, options)
    }

    /// Closes the association without losing a message.
    ///
    /// It sends what is queued, and waits until every message has arrived at the host of the peer, for
    /// `timeout` at most. The peer may not have read them yet, and loses them without an error here if it
    /// closes its socket first. After this call, `send` fails with
    /// [`SendError::Closed`] on every clone of the writer.
    ///
    /// The [`Reader`] returns the last messages of the peer, then `None`. Go on reading, or drop the
    /// reader: a peer that still has many messages to send cannot finish otherwise.
    ///
    /// If you drop the future after its first poll, the writer closes all the same. If several clones
    /// close, the earliest timeout counts.
    ///
    /// # Errors
    ///
    /// After an error, the peer may not have received every message that `send` accepted.
    ///
    /// - `TimedOut`: the association did not end within `timeout`, or the peer no longer answers. What is
    ///   still queued is dropped.
    /// - `ConnectionReset`: the peer aborted the association, or started again while this waited.
    /// - `ConnectionAborted`: Linux aborted the association, because the peer broke the protocol.
    /// - `BrokenPipe`: the peer shut the association down, and queued messages were dropped.
    /// - `InvalidInput`: a message was dropped earlier, because the association does not have its stream,
    ///   or because it was longer than the send buffer. The peer has received the others.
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
    /// use oxirush_sctp::driver::{self, DriverConfig};
    /// use oxirush_sctp::SendOptions;
    /// use std::time::Duration;
    ///
    /// let (writer, mut reader) = driver::spawn(client, DriverConfig::default())?;
    /// writer.send(b"bye".to_vec(), SendOptions::new()).await?;
    /// writer.close(Duration::from_secs(5)).await?;
    ///
    /// // The peer has the message, and both sides are at the end
    /// assert!(server.recv().await?.is_some());
    /// assert!(server.recv().await?.is_none());
    /// assert!(reader.recv().await.is_none());
    /// # Ok(())
    /// # }
    /// ```
    pub async fn close(mut self, timeout: Duration) -> std::io::Result<()> {
        self.socket.options().core.closes();
        let kind = std::io::ErrorKind::BrokenPipe;
        self.shared.close((kind, "the writer was closed".into()));
        // At most 136 years, which `Instant` can hold
        let timeout = timeout.min(Duration::from_secs(u32::MAX.into()));
        let deadline = tokio::time::Instant::now() + timeout;
        self.shared.deadline.send_modify(|earliest| {
            *earliest = Some(earliest.map_or(deadline, |other| other.min(deadline)));
        });
        match self.ended.wait_for(Option::is_some).await {
            Ok(ended) => ended.clone().unwrap_or(Ok(())),
            // The runtime of the task was shut down
            Err(_) => Err((kind, TASK_IS_GONE.into())),
        }
        .map_err(error_of)
    }
}

impl Writer<OneToManyEndpoint> {
    /// Queues a message for the association `assoc_id`.
    ///
    /// It waits while the queue is full. The message is not sent yet when this returns. If the
    /// association does not exist, the message is dropped later, without an error here.
    ///
    /// # Errors
    ///
    /// - [`SendError::Overloaded`]: the queue is overloaded, unless you chose [`OnOverload::Wait`].
    /// - [`SendError::Empty`]: the payload is empty.
    pub async fn send(
        &self,
        assoc_id: AssociationId,
        payload: Vec<u8>,
        options: SendOptions,
    ) -> Result<(), SendError> {
        self.queue(assoc_id, payload, options).await
    }

    /// Queues a message for the association `assoc_id` without waiting.
    ///
    /// # Errors
    ///
    /// - [`SendError::Full`]: the queue is full.
    /// - [`SendError::Overloaded`]: the queue is overloaded, also with [`OnOverload::Wait`].
    /// - [`SendError::Empty`]: the payload is empty.
    pub fn try_send(
        &self,
        assoc_id: AssociationId,
        payload: Vec<u8>,
        options: SendOptions,
    ) -> Result<(), SendError> {
        self.try_queue(assoc_id, payload, options)
    }

    /// Shuts one association down. The messages that you queued for it before are delivered first.
    ///
    /// This does not wait. To learn when the association has ended, subscribe the endpoint to
    /// [`Event::Association`][crate::Event::Association] before [`spawn`], and read with the [`Reader`].
    ///
    /// Later messages for the association are dropped. If the endpoint does not have the association,
    /// nothing happens.
    pub fn shutdown(&self, assoc_id: AssociationId) {
        // The writer of an endpoint is never closed
        let _ = self.shared.queue(Queued {
            assoc_id,
            payload: Vec::new(),
            options: SendOptions::new(),
            since: Instant::now(),
            permits: 0,
        });
    }
}

impl<S> Writer<S> {
    /// Returns the socket, for example to start an association of an endpoint, or to read a status.
    ///
    /// A message that you receive on it does not reach the [`Reader`].
    ///
    /// The socket stays open until the tasks have ended and you have dropped every writer.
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
    /// # let server = listener.local_addr()?;
    /// use oxirush_sctp::driver::{self, DriverConfig};
    /// use oxirush_sctp::SendOptions;
    ///
    /// let socket = Socket::new_v4(SocketToAssociation::OneToMany)?;
    /// let (writer, _reader) = driver::spawn(socket.into_endpoint(5)?, DriverConfig::default())?;
    /// let id = writer.socket().connect(&[server])?;
    /// writer.send(id, b"hello".to_vec(), SendOptions::new()).await?;
    /// # let (server, _) = listener.accept().await?;
    /// # assert!(server.recv().await?.is_some());
    /// # Ok(())
    /// # }
    /// ```
    pub fn socket(&self) -> &S {
        &self.socket
    }

    async fn queue(
        &self,
        assoc_id: AssociationId,
        payload: Vec<u8>,
        options: SendOptions,
    ) -> Result<(), SendError> {
        if payload.is_empty() {
            return Err(SendError::Empty);
        }
        loop {
            self.check_closed()?;
            if !self.in_overload() {
                break;
            }
            if self.shared.config.on_overload == OnOverload::Refuse {
                return Err(self.refuse(payload.len()));
            }
            let relieved = self.shared.relieved.notified();
            if !self.in_overload() {
                break;
            }
            // The state is looked at again each interval, for an overload that ended while
            // nothing was queued.
            let _ = tokio::time::timeout(self.shared.config.interval, relieved).await;
        }
        let permits = self.permits(payload.len());
        // The room is closed after the reason is set, which `enqueue` returns
        if let Ok(permit) = self.shared.room.acquire_many(permits).await {
            permit.forget();
        }
        self.enqueue(assoc_id, payload, options, permits)
    }

    fn try_queue(
        &self,
        assoc_id: AssociationId,
        payload: Vec<u8>,
        options: SendOptions,
    ) -> Result<(), SendError> {
        self.check_closed()?;
        if payload.is_empty() {
            return Err(SendError::Empty);
        }
        if self.in_overload() {
            return Err(self.refuse(payload.len()));
        }
        let permits = self.permits(payload.len());
        match self.shared.room.try_acquire_many(permits) {
            Ok(permit) => permit.forget(),
            Err(tokio::sync::TryAcquireError::NoPermits) => return Err(SendError::Full),
            // As for `send`
            Err(tokio::sync::TryAcquireError::Closed) => {}
        }
        self.enqueue(assoc_id, payload, options, permits)
    }

    /// Returns the state of the queue and its counters.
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
    /// use oxirush_sctp::driver::{self, DriverConfig};
    /// use oxirush_sctp::SendOptions;
    ///
    /// let (writer, _) = driver::spawn(client, DriverConfig::default())?;
    /// let (_, _reader) = driver::spawn(server, DriverConfig::default())?;
    /// writer.send(vec![1, 2, 3], SendOptions::new()).await?;
    /// let overload = writer.overload();
    /// assert!(!overload.overloaded);
    /// assert_eq!(overload.refused, 0);
    /// # Ok(())
    /// # }
    /// ```
    pub fn overload(&self) -> Overload {
        let shared = &self.shared;
        let window = *lock(&shared.window);
        Overload {
            overloaded: self.in_overload(),
            min: window.min,
            p50: window.p50,
            p99: window.p99,
            queued: shared.length.load(Ordering::Relaxed),
            queued_octets: shared.octets.load(Ordering::Relaxed),
            sent: shared.sent.load(Ordering::Relaxed),
            refused: shared.refused.load(Ordering::Relaxed),
            refused_octets: shared.refused_octets.load(Ordering::Relaxed),
            failed: shared.failed.load(Ordering::Relaxed),
        }
    }

    // In overload, unless the queue is empty: an empty queue does not stand, and the task
    // that would end the overload has nothing to send meanwhile.
    fn in_overload(&self) -> bool {
        self.shared.overloaded.load(Ordering::Acquire)
            && self.shared.length.load(Ordering::Acquire) > 0
    }

    fn refuse(&self, octets: usize) -> SendError {
        self.shared.refused.fetch_add(1, Ordering::Relaxed);
        self.shared
            .refused_octets
            .fetch_add(octets as u64, Ordering::Relaxed);
        SendError::Overloaded
    }

    // The permits of a message: its octets, at least one, at most the room of the queue.
    fn permits(&self, octets: usize) -> u32 {
        let most = self
            .shared
            .config
            .max_queued
            .clamp(1, Semaphore::MAX_PERMITS);
        u32::try_from(octets.clamp(1, most)).unwrap_or(u32::MAX)
    }

    fn enqueue(
        &self,
        assoc_id: AssociationId,
        payload: Vec<u8>,
        options: SendOptions,
        permits: u32,
    ) -> Result<(), SendError> {
        let queued = self.shared.queue(Queued {
            assoc_id,
            payload,
            options,
            since: Instant::now(),
            permits: permits as usize,
        });
        queued.map_err(|reason| SendError::Closed(error_of(reason)))
    }

    fn check_closed(&self) -> Result<(), SendError> {
        match &*lock(&self.shared.closed) {
            Some(reason) => Err(SendError::Closed(error_of(reason.clone()))),
            None => Ok(()),
        }
    }
}

/// The messages, notifications and errors that a socket received.
///
/// [`spawn`] returns it. If you drop it, the socket is no longer read.
#[derive(Debug)]
pub struct Reader {
    received: mpsc::Receiver<std::io::Result<NotificationOrData>>,
}

impl Reader {
    /// Returns the next message, notification or error.
    ///
    /// `None` means that the association was shut down, or that the reader stopped after an error. The
    /// reader goes on after an `InvalidData` error (a message that was too long), and stops after any
    /// other.
    ///
    /// # Examples
    ///
    /// ```
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// use oxirush_sctp::driver::{self, DriverConfig};
    /// use oxirush_sctp::{NotificationOrData, SendOptions, Socket, SocketToAssociation};
    ///
    /// let socket = Socket::new_v4(SocketToAssociation::OneToOne)?;
    /// socket.bind("127.0.0.1:0".parse()?)?;
    /// let listener = socket.listen(5)?;
    /// let client = Socket::new_v4(SocketToAssociation::OneToOne)?;
    /// let client = client.connect(listener.local_addr()?).await?;
    /// let (server, _) = listener.accept().await?;
    /// let (_writer, mut reader) = driver::spawn(server, DriverConfig::default())?;
    ///
    /// // The client sends one message and closes the association
    /// client.send(b"hello", SendOptions::new()).await?;
    /// drop(client);
    /// let Some(Ok(NotificationOrData::Data(message))) = reader.recv().await else {
    ///     unreachable!()
    /// };
    /// assert_eq!(message.payload, b"hello");
    /// assert!(reader.recv().await.is_none());
    /// # Ok(())
    /// # }
    /// ```
    pub async fn recv(&mut self) -> Option<std::io::Result<NotificationOrData>> {
        self.received.recv().await
    }

    /// Receives up to `limit` messages, notifications and errors, and returns how many.
    ///
    /// It waits for the first one, and appends them to `out`. The number is 0 where
    /// [`recv`][Self::recv] returns `None`, or if `limit` is 0.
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
    /// use oxirush_sctp::driver::{self, DriverConfig};
    /// use oxirush_sctp::SendOptions;
    ///
    /// let (writer, _) = driver::spawn(client, DriverConfig::default())?;
    /// let (_, mut reader) = driver::spawn(server, DriverConfig::default())?;
    /// for index in 0..10_u8 {
    ///     writer.send(vec![index], SendOptions::new()).await?;
    /// }
    /// let mut received = Vec::new();
    /// while received.len() < 10 {
    ///     reader.recv_many(&mut received, 64).await;
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub async fn recv_many(
        &mut self,
        out: &mut Vec<std::io::Result<NotificationOrData>>,
        limit: usize,
    ) -> usize {
        self.received.recv_many(out, limit).await
    }

    /// Returns the channel of the reader, for example to make a `Stream` with `tokio_stream`.
    pub fn into_inner(self) -> mpsc::Receiver<std::io::Result<NotificationOrData>> {
        self.received
    }
}

/// Starts the two tasks of a socket, on the current Tokio runtime.
///
/// It also turns on [`set_nodelay`][crate::SocketOptions::set_nodelay].
///
/// Set the options and subscribe to events before you call it. The driver keeps the socket, and
/// [`Writer::socket`] gives access to it.
///
/// Call [`Writer::close`] at the end. If you drop the reader and every writer instead, the socket is
/// closed once the queue is sent, and the peer may not receive the last messages. See
/// [Closing][self#closing] for an endpoint.
///
/// # Errors
///
/// Returns the error of the kernel if the socket refuses the option.
///
/// # Panics
///
/// Panics outside a Tokio runtime, if the time driver of the runtime is not enabled, or if
/// [`DriverConfig::batch`] is 0.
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
/// use oxirush_sctp::driver::{self, DriverConfig};
/// use oxirush_sctp::{NotificationOrData, SendOptions};
///
/// // The client sends, the server receives
/// let (writer, _) = driver::spawn(client, DriverConfig::default())?;
/// let (_, mut reader) = driver::spawn(server, DriverConfig::default())?;
/// writer.send(b"NG SETUP REQUEST".to_vec(), SendOptions::new().ppid(60)).await?;
/// let Some(Ok(NotificationOrData::Data(message))) = reader.recv().await else {
///     unreachable!()
/// };
/// assert_eq!(message.ppid, 60);
/// # Ok(())
/// # }
/// ```
pub fn spawn<S: Batched>(socket: S, config: DriverConfig) -> std::io::Result<(Writer<S>, Reader)> {
    assert!(
        config.batch > 0,
        "invalid batch: expected at least 1, found 0"
    );
    // Linux takes no more messages in a call
    let batch = config.batch.min(1024);
    let config = DriverConfig { batch, ..config };
    // It panics without the timers of the runtime, as the writer's task would later
    drop(tokio::time::sleep(Duration::ZERO));
    socket.options().set_nodelay(true)?;
    let socket = Arc::new(socket);
    let (ended, receiver) = watch::channel(None);
    let shared = Arc::new(Shared::new(config));
    let (tx, rx) = mpsc::channel(config.reader_capacity.max(1));
    let reading = tokio::spawn(read(socket.clone(), tx, shared.clone()));
    let stopped = Stopped(shared.clone());
    tokio::spawn(write(socket.clone(), stopped, reading, ended));
    let writer = Writer {
        shared,
        ended: receiver,
        socket,
    };
    Ok((writer, Reader { received: rx }))
}

async fn read<S: Batched>(
    socket: Arc<S>,
    tx: mpsc::Sender<std::io::Result<NotificationOrData>>,
    shared: Arc<Shared>,
) {
    let batch = shared.config.batch;
    // The association of a connected socket has ended: the writer accepts nothing more once the
    // reader has said so
    let end = |kind, text: String| {
        if S::ONE_ASSOCIATION {
            shared.close((kind, text));
        }
    };
    let mut out = Vec::with_capacity(batch);
    loop {
        out.clear();
        // Until the reader is dropped, which ends the task and lets the socket go.
        let received = {
            let mut closed = std::pin::pin!(tx.closed());
            std::future::poll_fn(|cx| {
                if closed.as_mut().poll(cx).is_ready() {
                    return Poll::Ready(None);
                }
                let core = socket.options().core;
                core.poll_recv_many(cx, &mut out, batch).map(Some)
            })
            .await
        };
        match received {
            None => return,
            Some(Ok(0)) => {
                let text = "the association was shut down";
                return end(std::io::ErrorKind::BrokenPipe, text.into());
            }
            Some(Ok(_)) => {
                for item in out.drain(..) {
                    if tx.send(Ok(item)).await.is_err() {
                        return;
                    }
                }
            }
            Some(Err(error)) => {
                // A message that was discarded leaves the socket readable: the others go on.
                let lasting = error.kind() != std::io::ErrorKind::InvalidData;
                if lasting {
                    end(error.kind(), error.to_string());
                }
                if tx.send(Err(error)).await.is_err() || lasting {
                    return;
                }
            }
        }
    }
}

/// The key of the association of a message: all one on a connected socket.
type Key = AssociationId;

/// Sojourns in powers of two of microseconds, from under 1 µs to over 2^39 µs.
const BUCKETS: usize = 40;

/// The sojourns of the current interval.
struct Interval {
    start: Instant,
    min: Option<Duration>,
    counts: [u64; BUCKETS],
    total: u64,
    ceiling: Duration,
    /// Sojourns above the ceiling.
    late: u64,
    /// Intervals in a row with more than 1 % of late sojourns.
    above_ceiling: u32,
}

impl Interval {
    fn new(start: Instant, ceiling: Duration) -> Self {
        Self {
            start,
            ceiling,
            late: 0,
            min: None,
            counts: [0; BUCKETS],
            total: 0,
            above_ceiling: 0,
        }
    }

    fn record(&mut self, sojourn: Duration) {
        self.min = Some(self.min.map_or(sojourn, |min| min.min(sojourn)));
        let micros = sojourn.as_micros().max(1);
        let bucket = (u128::BITS - micros.leading_zeros()) as usize;
        self.counts[bucket.min(BUCKETS - 1)] += 1;
        self.total += 1;
        self.late += u64::from(sojourn > self.ceiling);
    }

    // The upper end of the bucket of percentile `percent`.
    fn percentile(&self, percent: u64) -> Duration {
        let rank = (self.total * percent).div_ceil(100).max(1);
        let mut seen = 0;
        for (bucket, count) in self.counts.iter().enumerate() {
            seen += count;
            if seen >= rank {
                return Duration::from_micros(1 << bucket);
            }
        }
        Duration::MAX
    }
}

/// The messages of the writer's task that are not sent yet, each association's in its order,
/// and the associations in their turns.
#[derive(Default)]
struct Pending {
    queues: HashMap<Key, VecDeque<Queued>>,
    turns: VecDeque<Key>,
}

impl Pending {
    fn push_back(&mut self, key: Key, message: Queued) {
        let queue = self.queues.entry(key).or_default();
        if queue.is_empty() {
            self.turns.push_back(key);
        }
        queue.push_back(message);
    }

    // Back at the front of the queues of their associations, as the next of each.
    fn push_front(&mut self, messages: Vec<(Key, Queued)>) {
        for (key, message) in messages.into_iter().rev() {
            let queue = self.queues.entry(key).or_default();
            if queue.is_empty() {
                self.turns.push_front(key);
            }
            queue.push_front(message);
        }
    }

    // A batch: the associations in turns, a few messages of each a turn.
    fn batch(&mut self, config: &DriverConfig, batch: &mut Vec<(Key, Queued)>) {
        while batch.len() < config.batch {
            let Some(key) = self.turns.pop_front() else {
                break;
            };
            let queue = self.queues.get_mut(&key).expect("a turn has its queue");
            let take = config
                .per_association
                .max(1)
                .min(config.batch - batch.len());
            for _ in 0..take {
                match queue.pop_front() {
                    Some(message) => batch.push((key, message)),
                    None => break,
                }
            }
            if queue.is_empty() {
                self.queues.remove(&key);
            } else {
                self.turns.push_back(key);
            }
        }
    }

    // Every message of association `key`, which is dropped.
    fn remove(&mut self, key: Key) -> VecDeque<Queued> {
        self.turns.retain(|turn| *turn != key);
        self.queues.remove(&key).unwrap_or_default()
    }

    fn drain(&mut self) -> impl Iterator<Item = Queued> + '_ {
        self.turns.clear();
        self.queues.drain().flat_map(|(_, queue)| queue)
    }
}

const TASK_IS_GONE: &str = "the task of the writer is gone";

// Fails what is queued when the writer's task ends in another way than its own: a panic, or the
// end of its runtime. Nothing is left otherwise.
struct Stopped(Arc<Shared>);

impl Drop for Stopped {
    fn drop(&mut self) {
        let shared = &self.0;
        shared.close((std::io::ErrorKind::BrokenPipe, TASK_IS_GONE.into()));
        lock(&shared.queue).clear();
        // The task had taken some of them from the queue
        let left = shared.length.swap(0, Ordering::AcqRel);
        shared.failed.fetch_add(left as u64, Ordering::Relaxed);
        shared.octets.store(0, Ordering::Relaxed);
    }
}

// The writer's task, up to its end: the last writer has gone, the association has ended, or a
// writer has closed.
async fn write<S: Batched>(
    socket: Arc<S>,
    stopped: Stopped,
    reading: JoinHandle<()>,
    ended: watch::Sender<Ended>,
) {
    let shared = &*stopped.0;
    let mut pending = Pending::default();
    let mut batch = Vec::with_capacity(shared.config.batch);
    let result = {
        let core = socket.options().core;
        let mut sending = pin!(send_queued(&*socket, shared, &mut pending, &mut batch));
        // Without a reader, what the peer sends would fill the receive buffer. A peer that finds
        // no room may stop reading, and the association does not end before it has sent all.
        let mut discarding = pin!(async {
            let mut deadline = shared.deadline.subscribe();
            let _ = deadline.wait_for(Option::is_some).await;
            let _ = reading.await;
            loop {
                match core.recv().await {
                    Ok(Some(_)) => {}
                    Err(error) if error.kind() == std::io::ErrorKind::InvalidData => {}
                    _ => std::future::pending::<()>().await,
                }
            }
        });
        let mut late = pin!(shared.at_deadline());
        poll_fn(|cx| {
            if let Poll::Ready(result) = sending.as_mut().poll(cx) {
                return Poll::Ready(result);
            }
            let _ = discarding.as_mut().poll(cx);
            late.as_mut().poll(cx).map(|()| {
                let text = "the association did not end within the timeout";
                Err((std::io::ErrorKind::TimedOut, text.into()))
            })
        })
        .await
    };
    if let Err(reason) = &result {
        // What is left fails, and so do later sends
        shared.close(reason.clone());
        let mut lost: Vec<Queued> = batch.into_iter().map(|(_, message)| message).collect();
        lost.extend(pending.drain());
        lost.extend(lock(&shared.queue).drain(..));
        shared.left(0, 0, &lost);
        set_overload(shared, false);
        // The peer may still take what the socket holds: the association ends then
        let _ = socket.options().core.shutdown(Shutdown::Write);
    }
    let _ = ended.send(Some(result));
}

// Sends what is queued, as it comes. A failure leaves what was not sent in `pending` and
// `batch`.
async fn send_queued<S: Batched>(
    socket: &S,
    shared: &Shared,
    pending: &mut Pending,
    batch: &mut Vec<(Key, Queued)>,
) -> Result<(), Reason> {
    let config = shared.config;
    let core = socket.options().core;
    let mut interval = Interval::new(Instant::now(), config.ceiling);
    // The first message that was dropped alone
    let mut dropped = None;
    loop {
        // What is queued now: a batch never waits to fill.
        for message in std::mem::take(&mut *lock(&shared.queue)) {
            pending.push_back(message.assoc_id, message);
        }
        if pending.turns.is_empty() {
            close_interval(shared, &mut interval, Instant::now(), true);
            let queued = shared.queued.notified();
            let closed = lock(&shared.closed).is_some();
            if lock(&shared.queue).is_empty() {
                if closed {
                    // It fails for an association that has ended: the wait says how
                    let _ = core.shutdown(Shutdown::Write);
                    let gone = core.wait_until_gone().await;
                    gone.map_err(|error| (error.kind(), error.to_string()))?;
                    return dropped.map_or(Ok(()), Err);
                }
                if shared.writers.load(Ordering::Acquire) == 0 {
                    return Ok(());
                }
                queued.await;
            }
            continue;
        }
        pending.batch(&config, batch);
        if batch[0].1.is_shutdown() {
            // It fails for an association that has ended
            let _ = core.send_control(crate::consts::SCTP_EOF, batch[0].0, &[]);
            let rest = batch.split_off(1);
            batch.clear();
            pending.push_front(rest);
            continue;
        }
        let sent = loop {
            let messages: Vec<(AssociationId, &[u8], SendOptions)> = batch
                .iter()
                .take_while(|(_, message)| !message.is_shutdown())
                .map(|(_, message)| {
                    (
                        message.assoc_id,
                        message.payload.as_slice(),
                        message.options,
                    )
                })
                .collect();
            let send = poll_fn(|cx| core.poll_send_many(cx, &messages));
            let left = config
                .interval
                .saturating_sub(interval.start.elapsed())
                .max(Duration::from_millis(1));
            match tokio::time::timeout(left, send).await {
                // Linux has no memory for the message now, and may have it soon
                Ok(Err(error)) if error.kind() == std::io::ErrorKind::OutOfMemory => {
                    tokio::time::sleep(left.min(Duration::from_millis(10))).await;
                }
                Ok(sent) => break sent,
                Err(_) => {}
            }
            // The socket takes nothing for an interval: the queue stands as long as its first
            // message waits, which the interval counts.
            let now = Instant::now();
            if now.duration_since(interval.start) >= config.interval {
                if let Some(oldest) = batch.iter().map(|(_, message)| message.since).min() {
                    interval.record(now.saturating_duration_since(oldest));
                }
                close_interval(shared, &mut interval, now, false);
            }
        };
        let now = Instant::now();
        let (count, failure) = match sent {
            Ok(count) => (count, None),
            Err(error) => (0, Some(error)),
        };
        let mut rest = batch.split_off(count);
        let mut octets = 0;
        for (_, message) in batch.drain(..) {
            interval.record(now.saturating_duration_since(message.since));
            octets += message.permits;
        }
        let mut lost: Vec<Queued> = Vec::new();
        if let Some(error) = failure {
            let (key, _) = rest[0];
            if error.kind() == std::io::ErrorKind::InvalidInput {
                // This message alone: a stream that the association does not have, or a
                // message longer than the send buffer.
                lost.push(rest.remove(0).1);
                dropped.get_or_insert((error.kind(), format!("dropped a message: {error}")));
            } else if S::ONE_ASSOCIATION {
                // The association is done
                *batch = rest;
                return Err((error.kind(), error.to_string()));
            } else {
                // The association of an endpoint that ended, or that it has not.
                let (gone, kept): (Vec<_>, Vec<_>) = rest.drain(..).partition(|(of, _)| *of == key);
                lost.extend(gone.into_iter().map(|(_, message)| message));
                lost.extend(pending.remove(key));
                rest = kept;
            }
        }
        pending.push_front(rest);
        shared.left(count, octets, &lost);
        if interval.start.elapsed() >= config.interval {
            close_interval(shared, &mut interval, Instant::now(), false);
        }
        // The other tasks of the thread, such as a reader of the same host, run between two
        // batches: one that falls behind by more than its receive buffer holds makes Linux
        // drop packets, which wait a retransmission timeout, a second or more.
        tokio::task::yield_now().await;
    }
}

// The end of an interval: its shortest sojourn says whether the queue stands, and its late
// ones count toward the slower trigger. An empty queue stands no more.
fn close_interval(shared: &Shared, interval: &mut Interval, now: Instant, empty: bool) {
    let config = &shared.config;
    if interval.total > 0 {
        let window = Window {
            min: interval.min.unwrap_or_default(),
            p50: interval.percentile(50),
            p99: interval.percentile(99),
        };
        *lock(&shared.window) = window;
        let above_ceiling = if interval.late * 100 > interval.total {
            interval.above_ceiling + 1
        } else {
            0
        };
        let overloaded = !empty
            && (window.min > config.target || above_ceiling >= config.ceiling_intervals.max(1));
        set_overload(shared, overloaded);
        *interval = Interval::new(now, config.ceiling);
        interval.above_ceiling = above_ceiling;
    } else if empty {
        set_overload(shared, false);
        interval.start = now;
    }
}

fn set_overload(shared: &Shared, overloaded: bool) {
    let was = shared.overloaded.swap(overloaded, Ordering::AcqRel);
    if was && !overloaded {
        shared.relieved.notify_waiters();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const CEILING: Duration = Duration::from_millis(100);

    // A writer without a task, and without a socket
    fn writer(config: DriverConfig) -> Writer<()> {
        Writer {
            shared: Arc::new(Shared::new(config)),
            ended: watch::channel(None).1,
            socket: Arc::new(()),
        }
    }

    fn queued(byte: u8) -> Queued {
        Queued {
            assoc_id: 0,
            payload: vec![byte],
            options: SendOptions::new(),
            since: Instant::now(),
            permits: 1,
        }
    }

    fn micros(sojourn: u64) -> Duration {
        Duration::from_micros(sojourn)
    }

    /// A percentile of an interval is rounded up to a power of two of microseconds. The first
    /// holds a sojourn under a microsecond, and the last each one past it.
    #[test]
    fn an_interval_has_the_percentiles_of_its_sojourns() {
        let mut interval = Interval::new(Instant::now(), CEILING);
        for _ in 0..98 {
            interval.record(micros(3));
        }
        for _ in 0..2 {
            interval.record(micros(1000));
        }
        assert_eq!((interval.total, interval.min), (100, Some(micros(3))));
        assert_eq!(interval.percentile(50), micros(4));
        assert_eq!(interval.percentile(99), micros(1024));

        let mut interval = Interval::new(Instant::now(), CEILING);
        interval.record(Duration::from_nanos(10));
        assert_eq!(interval.percentile(99), micros(2));
        interval.record(Duration::from_secs(1 << 40));
        assert_eq!(interval.percentile(100), micros(1 << 39));
        assert_eq!(interval.min, Some(Duration::from_nanos(10)));
    }

    /// The queue is in overload once the shortest sojourn of an interval is above the target,
    /// and not when it is at it or under it; an empty queue is in overload no more.
    #[test]
    fn the_shortest_sojourn_above_the_target_is_an_overload() {
        let shared = Shared::new(DriverConfig::default());
        for (min, empty, overloaded) in [
            (Duration::from_millis(1), false, false),
            (Duration::from_millis(5), false, false),
            (Duration::from_millis(6), false, true),
            (Duration::from_millis(6), true, false),
        ] {
            let mut interval = Interval::new(Instant::now(), CEILING);
            interval.record(min);
            interval.record(min * 2);
            close_interval(&shared, &mut interval, Instant::now(), empty);
            let state = shared.overloaded.load(Ordering::Acquire);
            assert_eq!(state, overloaded, "shortest {min:?}, empty {empty}");
            assert_eq!(shared.window.lock().unwrap().min, min);
            assert_eq!(interval.total, 0, "the next interval begins");
        }
    }

    /// The slower trigger: messages above the ceiling, and not at it, for `ceiling_intervals`
    /// intervals in a row.
    #[test]
    fn the_99th_percentile_above_the_ceiling_for_intervals_in_a_row_is_an_overload() {
        let shared = Shared::new(DriverConfig {
            target: Duration::from_secs(1),
            ceiling: CEILING,
            ceiling_intervals: 3,
            ..Default::default()
        });
        let mut interval = Interval::new(Instant::now(), CEILING);
        let mut close = |sojourn| {
            interval.record(micros(sojourn));
            close_interval(&shared, &mut interval, Instant::now(), false);
            shared.overloaded.load(Ordering::Acquire)
        };
        for _ in 0..5 {
            assert!(!close(100_000));
        }
        assert_eq!(
            [
                close(100_001),
                close(100_001),
                close(100_001),
                close(100_001)
            ],
            [false, false, true, true]
        );
        // An interval at it counts again from none
        assert_eq!([close(100_000), close(100_001)], [false, false]);
    }

    /// More than one message in a hundred is above the ceiling, and not one.
    #[test]
    fn one_message_in_a_hundred_above_the_ceiling_is_no_overload() {
        for (late, overloaded) in [(1, false), (2, true)] {
            let shared = Shared::new(DriverConfig {
                ceiling_intervals: 1,
                ..Default::default()
            });
            let mut interval = Interval::new(Instant::now(), CEILING);
            for index in 0..100 {
                let sojourn = if index < late { 100_001 } else { 70_000 };
                interval.record(micros(sojourn));
                // One at the target of the shortest sojourn
                interval.min = Some(Duration::ZERO);
            }
            close_interval(&shared, &mut interval, Instant::now(), false);
            assert_eq!(shared.overloaded.load(Ordering::Acquire), overloaded);
        }
    }

    /// A writer that has its room when the task stops, and puts its message in the queue after
    /// the task has emptied it for the last time: the message would stay there, and `send`
    /// would say that it was queued.
    #[test]
    fn a_message_is_not_queued_after_the_task_has_stopped() {
        let writer = writer(DriverConfig::default());
        writer.enqueue(0, vec![1], SendOptions::new(), 1).unwrap();
        *writer.shared.closed.lock().unwrap() =
            Some((std::io::ErrorKind::ConnectionReset, "reset".into()));
        let late = writer.enqueue(0, vec![2], SendOptions::new(), 1);
        let Err(SendError::Closed(error)) = late else {
            panic!("{late:?}");
        };
        assert_eq!(error.kind(), std::io::ErrorKind::ConnectionReset);
        assert_eq!(writer.shared.queue.lock().unwrap().len(), 1);
        assert_eq!(writer.overload().queued, 1);
    }

    /// An interval without a sojourn changes neither the window nor the state of a queue that
    /// stands; it ends the overload of one that is empty.
    #[test]
    fn an_interval_without_sojourns_leaves_the_window() {
        let shared = Shared::new(DriverConfig::default());
        shared.overloaded.store(true, Ordering::Release);
        let mut interval = Interval::new(Instant::now(), CEILING);
        close_interval(&shared, &mut interval, Instant::now(), false);
        assert!(shared.overloaded.load(Ordering::Acquire));
        let window = *shared.window.lock().unwrap();
        assert_eq!(
            (window.min, window.p50, window.p99),
            (Duration::ZERO, Duration::ZERO, Duration::ZERO)
        );
        let start = Instant::now();
        close_interval(&shared, &mut interval, start, true);
        assert!(!shared.overloaded.load(Ordering::Acquire));
        assert_eq!(interval.start, start);
    }

    /// The writers that wait are woken when the overload ends, and only then.
    #[test]
    fn the_end_of_the_overload_alone_wakes_the_waiters() {
        let shared = Shared::new(DriverConfig::default());
        let woken = |overloaded| {
            let notified = std::pin::pin!(shared.relieved.notified());
            set_overload(&shared, overloaded);
            let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
            notified.poll(&mut cx).is_ready()
        };
        assert!(!woken(false), "no overload ends");
        assert!(!woken(true), "an overload begins");
        assert!(!woken(true), "it goes on");
        assert!(woken(false), "it ends");
    }

    /// A batch takes the associations in turns, a few messages of each a turn, and no more
    /// than its size: one that went on past it would never end.
    #[test]
    fn a_batch_takes_the_associations_in_turns_up_to_its_size() {
        crate::bounded(|| async {
            let mut config = DriverConfig::default();
            (config.batch, config.per_association) = (5, 4);
            let mut pending = Pending::default();
            for byte in 0..4 {
                pending.push_back(1, queued(byte));
                pending.push_back(2, queued(10 + byte));
            }
            let mut batch = Vec::new();
            let mut taken = |pending: &mut Pending| {
                batch.clear();
                pending.batch(&config, &mut batch);
                batch
                    .iter()
                    .map(|(key, message)| (*key, message.payload[0]))
                    .collect::<Vec<_>>()
            };
            assert_eq!(
                taken(&mut pending),
                [(1, 0), (1, 1), (1, 2), (1, 3), (2, 10)]
            );
            assert_eq!(taken(&mut pending), [(2, 11), (2, 12), (2, 13)]);
            assert!(pending.turns.is_empty() && pending.queues.is_empty());
        });
    }

    /// A message put back is the next of its association, whose turn comes first when it had
    /// no other.
    #[test]
    fn a_message_put_back_is_the_next() {
        let config = DriverConfig {
            batch: 8,
            per_association: 8,
            ..Default::default()
        };
        let mut pending = Pending::default();
        pending.push_back(1, queued(1));
        pending.push_back(2, queued(10));
        pending.push_front(vec![(1, queued(0))]);
        pending.push_front(vec![(3, queued(20))]);
        let mut batch = Vec::new();
        pending.batch(&config, &mut batch);
        let taken: Vec<(Key, u8)> = batch
            .iter()
            .map(|(key, message)| (*key, message.payload[0]))
            .collect();
        assert_eq!(taken, [(3, 20), (1, 0), (1, 1), (2, 10)]);
    }

    /// What leaves the queue, sent or lost, gives back its place and its octets of room.
    #[test]
    fn what_leaves_the_queue_gives_its_room_back() {
        let config = DriverConfig {
            max_queued: 100,
            ..Default::default()
        };
        let writer = writer(config);
        for _ in 0..3 {
            writer
                .try_queue(0, vec![0; 30], SendOptions::new())
                .unwrap();
        }
        let full = writer.try_queue(0, vec![0; 30], SendOptions::new());
        assert!(matches!(full, Err(SendError::Full)), "{full:?}");
        let lost = Queued {
            permits: 30,
            ..queued(0)
        };
        writer.shared.left(1, 30, &[lost]);
        let overload = writer.overload();
        let counts = (overload.queued, overload.queued_octets);
        assert_eq!((counts, overload.sent, overload.failed), ((1, 30), 1, 1));
        writer
            .try_queue(0, vec![0; 70], SendOptions::new())
            .unwrap();
    }

    /// The writer's task sends what is queued, and waits for more when it has sent all: one
    /// that looped instead would hold the thread of its runtime, which the test has of its
    /// own.
    #[test]
    fn the_writer_waits_for_more_after_it_has_sent_all() {
        crate::bounded(|| async {
            let socket = crate::Socket::new_v4(crate::SocketToAssociation::OneToOne).unwrap();
            socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
            let listener = socket.listen(1).unwrap();
            let client = crate::Socket::new_v4(crate::SocketToAssociation::OneToOne).unwrap();
            let client = client.connect(listener.local_addr().unwrap()).await;
            let (server, _) = listener.accept().await.unwrap();
            let (writer, _reader) = spawn(client.unwrap(), DriverConfig::default()).unwrap();
            for payload in [&b"first"[..], b"second"] {
                writer
                    .send(payload.to_vec(), SendOptions::new())
                    .await
                    .unwrap();
                match server.recv().await.unwrap() {
                    Some(NotificationOrData::Data(message)) => assert_eq!(message.payload, payload),
                    other => panic!("{other:?}"),
                }
                // The task finds the queue empty, and waits
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        });
    }

    /// The messages of an association that is dropped leave its turns and the others stay;
    /// draining takes every message.
    #[test]
    fn the_messages_of_an_association_leave_the_pending_ones() {
        let mut pending = Pending::default();
        for byte in 0..3 {
            pending.push_back(1, queued(byte));
            pending.push_back(2, queued(10 + byte));
        }
        let removed: Vec<u8> = pending.remove(1).iter().map(|m| m.payload[0]).collect();
        assert_eq!(removed, [0, 1, 2]);
        assert_eq!(pending.turns, [2]);
        assert!(pending.remove(1).is_empty());
        let mut drained: Vec<u8> = pending.drain().map(|m| m.payload[0]).collect();
        drained.sort();
        assert_eq!(drained, [10, 11, 12]);
        assert!(pending.turns.is_empty() && pending.queues.is_empty());
    }

    /// A queue in overload that has emptied is in overload for no writer: the next message is
    /// queued, and the one after it refused.
    #[test]
    fn an_empty_queue_is_in_overload_for_no_writer() {
        let writer = writer(DriverConfig::default());
        writer.shared.overloaded.store(true, Ordering::Release);
        assert!(!writer.overload().overloaded);
        writer.try_queue(0, vec![1], SendOptions::new()).unwrap();
        assert!(writer.overload().overloaded);
        let refused = writer.try_queue(0, vec![2, 3], SendOptions::new());
        assert!(matches!(refused, Err(SendError::Overloaded)), "{refused:?}");
        let overload = writer.overload();
        assert_eq!((overload.refused, overload.refused_octets), (1, 2));
    }

    /// A message takes its octets of the room of the queue: at most all of it, and one at
    /// least.
    #[test]
    fn a_message_takes_its_octets_of_the_room() {
        let config = DriverConfig {
            max_queued: 100,
            ..Default::default()
        };
        let writer = writer(config);
        writer
            .try_queue(0, vec![0; 80], SendOptions::new())
            .unwrap();
        assert_eq!(writer.overload().queued_octets, 80);
        let full = writer.try_queue(0, vec![0; 80], SendOptions::new());
        assert!(matches!(full, Err(SendError::Full)), "{full:?}");
        writer
            .try_queue(0, vec![0; 20], SendOptions::new())
            .unwrap();
        assert_eq!(writer.overload().queued_octets, 100);

        let writer = self::writer(config);
        writer
            .try_queue(0, vec![0; 500], SendOptions::new())
            .unwrap();
        assert_eq!(writer.overload().queued_octets, 100);
    }

    /// A writer that has stopped says so before anything else, also of an empty message.
    #[test]
    fn a_stopped_writer_says_so_first() {
        let writer = writer(DriverConfig::default());
        *writer.shared.closed.lock().unwrap() =
            Some((std::io::ErrorKind::ConnectionReset, "reset".into()));
        match writer.try_queue(0, Vec::new(), SendOptions::new()) {
            Err(SendError::Closed(error)) => {
                assert_eq!(error.kind(), std::io::ErrorKind::ConnectionReset);
                assert_eq!(error.to_string(), "reset");
            }
            other => panic!("{other:?}"),
        }
    }

    /// A writer prints the state of its queue.
    #[test]
    fn a_writer_prints_its_overload() {
        let printed = format!("{:?}", writer(DriverConfig::default()));
        assert!(
            printed.starts_with("Writer { overload: Overload { overloaded: false"),
            "{printed}"
        );
    }

    /// A send error says why, and one of a writer that stopped has the error of the socket as
    /// its source.
    #[test]
    fn a_send_error_says_why() {
        use std::error::Error;
        assert_eq!(
            SendError::Overloaded.to_string(),
            "the send queue is overloaded"
        );
        assert_eq!(SendError::Full.to_string(), "the send queue is full");
        assert_eq!(
            SendError::Empty.to_string(),
            "invalid message: expected at least 1 octet, found 0"
        );
        let closed = SendError::Closed(std::io::Error::from_raw_os_error(libc::ECONNRESET));
        let reset = std::io::Error::from_raw_os_error(libc::ECONNRESET);
        assert_eq!(
            closed.to_string(),
            format!("the writer has stopped: {reset}")
        );
        let source = closed.source().expect("the error of the socket");
        let source = source.downcast_ref::<std::io::Error>().unwrap();
        assert_eq!(source.raw_os_error(), Some(libc::ECONNRESET));
        assert!(SendError::Full.source().is_none());
    }
}
