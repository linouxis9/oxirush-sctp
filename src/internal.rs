//! One registered descriptor and its record state, shared by the public socket roles.
use crate::types::internal::SndInfoWire;
use crate::{
    AssocChangeState, AssociationId, ConnState, Event, Notification, NotificationOrData,
    SendOptions, SocketToAssociation,
};
use std::future::poll_fn;
use std::net::SocketAddr;
use std::os::fd::{AsFd, AsRawFd, BorrowedFd, OwnedFd, RawFd};
use std::pin::pin;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll, ready};
use tokio::io::Interest;

mod ends;
#[cfg(fuzzing)]
pub(crate) mod fuzzing;
mod io;
mod notifications;
mod receive;
pub(crate) mod sys;
use ends::{End, Ends};
use io::{Io, Wait, Waited};
use receive::{DEFAULT_MAX_MESSAGE_SIZE, PartialMessage};

pub(crate) fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

// `None` for a call that would have waited.
fn unless_it_blocks<R>(result: std::io::Result<R>) -> Option<std::io::Result<R>> {
    match result {
        Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => None,
        result => Some(result),
    }
}

// What `recv` returns.
type Received = std::io::Result<Option<NotificationOrData>>;

#[derive(Debug, Default)]
struct Receiving {
    // The message that the socket has in parts, if any: it has one at most.
    partial: Option<PartialMessage>,
    // What was read and not returned yet, which the next calls return first, one each: the
    // end and the errors of discarded messages that a batch of reads found, and what a send
    // read to learn how the association had ended.
    pending: std::collections::VecDeque<Received>,
}

#[derive(Debug)]
pub(crate) struct SocketCore {
    io: Arc<Io>,
    style: SocketToAssociation,
    // Whether Linux closes the read side of the socket when the peer shuts down. It does not for
    // an endpoint, nor for a socket that `peeloff` gave.
    tells_shutdown: bool,
    // Held by every read while it calls the kernel, and until it has recorded what the kernel
    // told of the end of the association. A call that takes `sending` too takes it after.
    receiving: Mutex<Receiving>,
    // Whether `Receiving::pending` has something.
    has_pending: AtomicBool,
    max_message_size: AtomicUsize,
    // How `recv` and `send` of a one-to-one socket have ended. Linux reports the end of an
    // association once, to the call that happens to be there, or not at all: each call records
    // it here, and repeats it.
    ends: Ends,
    // A `close` waits for the end of the association. See `end_of`.
    closes: AtomicBool,
    // Whether the crate has subscribed to its own events (`own_events`). `recv` of a socket of
    // one association, and the sends of an endpoint that wait, learn of the end of an
    // association through them.
    hears: Mutex<bool>,
    // The caller has not asked for the association changes: they are not passed on.
    quiet_changes: AtomicBool,
    // The same of the notification that the peer shuts an association down.
    quiet_shutdowns: AtomicBool,
    // The association came up while its changes were the crate's alone: the notification of
    // that, which comes first, is not passed on to a caller who subscribes to them later.
    quiet_comm_up: AtomicBool,
    // Held by every send while it calls the kernel: a batch of sends counts on the room
    // that it found in the send buffer, which no send of another task takes meanwhile. A send
    // that the kernel tells of the end records it before it lets go.
    sending: Mutex<()>,
    // The wait of the last `poll_send` that had to wait.
    polled_wait: Mutex<Wait>,
}

std::thread_local! {
    // The buffers of the batches of reads of the thread, made at its first batch.
    static SLOTS: std::cell::RefCell<Option<sys::Slots>> = const { std::cell::RefCell::new(None) };
    // Whether each message of a batch of sends goes with `MSG_MORE`.
    static FLAGS: std::cell::RefCell<Vec<bool>> = const { std::cell::RefCell::new(Vec::new()) };
    // What the reads of a batch gave, kept for the vector's room.
    static RESULTS: std::cell::Cell<Vec<Received>> = const { std::cell::Cell::new(Vec::new()) };
}

// What the kernel counts in the send buffer for a message of `octets`, at most: its buffer
// and its chunk, 1216 octets for one of 200 and 2560 for one of 1400 on Linux 7.0, about
// twice its octets for a longer one, and three times when it is cut in small chunks.
fn queued_at_most(octets: usize) -> usize {
    octets.saturating_mul(3).saturating_add(2048)
}

// A message of a batch of sends: the association that it goes to, which a one-to-one socket
// ignores, its payload and its options.
pub(crate) trait Outgoing {
    fn parts(&self) -> (AssociationId, &[u8], SendOptions);
}

impl Outgoing for (&[u8], SendOptions) {
    fn parts(&self) -> (AssociationId, &[u8], SendOptions) {
        (0, self.0, self.1)
    }
}

impl Outgoing for (AssociationId, &[u8], SendOptions) {
    fn parts(&self) -> (AssociationId, &[u8], SendOptions) {
        *self
    }
}

// SCTP has no empty message, and Linux answers a bare `EINVAL`.
fn check_not_empty(messages: &[impl Outgoing]) -> std::io::Result<()> {
    if messages.iter().any(|message| message.parts().1.is_empty()) {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "invalid message: expected at least 1 octet, found 0",
        ));
    }
    Ok(())
}

fn style_name(style: SocketToAssociation) -> &'static str {
    match style {
        SocketToAssociation::OneToOne => "one-to-one",
        _ => "one-to-many",
    }
}

impl SocketCore {
    pub(crate) fn new(domain: libc::c_int, style: SocketToAssociation) -> std::io::Result<Self> {
        let fd = sys::sctp_socket_internal(domain, style)?;
        // The stream, payload protocol and association of each message. Accepted and
        // peeled-off sockets inherit the setting.
        sys::request_rcvinfo_internal(fd.as_fd())?;
        let core = Self::register(fd, style)?;
        if style == SocketToAssociation::OneToOne {
            core.hear_of_the_end()?;
        }
        Ok(core)
    }

    // Subscribes to the crate's own events, once: it returns whether this call did. They make
    // the socket readable when an association ends. Linux reports an abort as an error alone
    // otherwise, which wakes `recv` of a one-to-one socket and not a caller of `poll_recv`, who
    // waits for the socket to be readable; and it tells an endpoint nothing.
    fn hear_of_the_end(&self) -> std::io::Result<bool> {
        let mut hears = lock(&self.hears);
        if *hears {
            return Ok(false);
        }
        sys::sctp_subscribe_events_internal(self.as_fd(), self.own_events(), true)?;
        *hears = true;
        Ok(true)
    }

    fn own_events(&self) -> &'static [Event] {
        if self.tells_shutdown {
            &[Event::Association]
        } else {
            &[Event::Association, Event::Shutdown]
        }
    }

    // Has a send that found no room hear of the changes of the associations. An endpoint
    // subscribes to them now and not before: Linux keeps the notifications until a task
    // receives. They fill the receive buffer of an endpoint that only sends, and Linux then
    // drops the packets of new associations.
    fn hear_of_changes(&self) {
        if self.tells_shutdown {
            return;
        }
        // Without its descriptor, a send from a peeled-off socket hears of them when a task receives
        let _ = self.io.watch_changes();
        if self.hear_of_the_end().is_ok_and(|begins| begins) {
            // An association may have ended since the sends that wait were tried
            self.io.wake_senders();
        }
    }

    // Sets whether the caller gets the notifications of `event`.
    fn pass_on(&self, event: Event, on: bool) {
        match event {
            Event::Association => self.quiet_changes.store(!on, Ordering::Release),
            Event::Shutdown => self.quiet_shutdowns.store(!on, Ordering::Release),
            _ => {}
        }
    }

    // Whether `notification` is not for the caller: an association change or a shutdown that
    // the caller has not subscribed to, or the notification that the association came up,
    // which came while it had not.
    fn quiet(&self, notification: &Notification) -> bool {
        let change = match notification {
            Notification::AssociationChange(change) => change,
            Notification::Shutdown(_) => return self.quiet_shutdowns.load(Ordering::Acquire),
            _ => return false,
        };
        if change.state == AssocChangeState::CommUp
            && self.quiet_comm_up.swap(false, Ordering::AcqRel)
        {
            return true;
        }
        self.quiet_changes.load(Ordering::Acquire)
    }

    fn register(fd: OwnedFd, style: SocketToAssociation) -> std::io::Result<Self> {
        let mut io = Io::new(fd)?;
        if style == SocketToAssociation::OneToMany {
            io.watch_changes()?;
            io.by_timer = sys::sndbuf_policy();
        }
        Ok(Self {
            io: Arc::new(io),
            style,
            tells_shutdown: style == SocketToAssociation::OneToOne,
            receiving: Mutex::new(Receiving::default()),
            has_pending: AtomicBool::new(false),
            max_message_size: AtomicUsize::new(DEFAULT_MAX_MESSAGE_SIZE),
            ends: Ends::default(),
            closes: AtomicBool::new(false),
            hears: Mutex::new(false),
            quiet_changes: AtomicBool::new(true),
            quiet_shutdowns: AtomicBool::new(true),
            quiet_comm_up: AtomicBool::new(false),
            sending: Mutex::new(()),
            polled_wait: Mutex::new(Wait::default()),
        })
    }

    pub(crate) fn from_association(fd: OwnedFd) -> std::io::Result<Self> {
        // accept and peeloff return a single-association descriptor. Linux keeps SO_TYPE as
        // SOCK_SEQPACKET on peeled-off associations, so their role cannot be inferred from it.
        Self::register(fd, SocketToAssociation::OneToOne)
    }

    // A descriptor of one association that the crate did not make.
    pub(crate) fn import(fd: OwnedFd) -> std::io::Result<Self> {
        sys::request_rcvinfo_internal(fd.as_fd())?;
        let core = Self::from_association(fd)?;
        for event in [Event::Association, Event::Shutdown] {
            let on = sys::sctp_event_subscribed_internal(core.as_fd(), event)?;
            core.pass_on(event, on);
        }
        core.hear_of_the_end()?;
        if core.association_is_gone() {
            // Its end came before the subscription: `recv` does not wait for it
            core.end_reads();
        }
        Ok(core)
    }

    // An error for a `call` that is not for this kind of socket.
    pub(crate) fn require_style(
        &self,
        style: SocketToAssociation,
        call: &str,
    ) -> std::io::Result<()> {
        if self.style == style {
            return Ok(());
        }
        Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!(
                "invalid socket for `{call}`: expected {}, found {}",
                style_name(style),
                style_name(self.style)
            ),
        ))
    }

    pub(crate) fn max_message_size(&self) -> usize {
        self.max_message_size.load(Ordering::Relaxed)
    }

    pub(crate) fn set_max_message_size(&self, octets: usize) {
        self.max_message_size.store(octets, Ordering::Relaxed);
    }

    pub(crate) async fn connect(self, addrs: &[SocketAddr]) -> std::io::Result<Self> {
        self.require_style(SocketToAssociation::OneToOne, "connect")?;
        let assoc_id = sys::initiate_connect(self.as_fd(), addrs)?;
        loop {
            // Failure can make a socket readable when an association event is queued. Successful
            // connection leaves that event queued for the first receive.
            let mut guard = self
                .io
                .fd
                .ready(Interest::READABLE | Interest::WRITABLE)
                .await?;
            // The error after the status: Linux sets it before it deletes the association
            let status = sys::sctp_get_status_internal(self.as_fd(), assoc_id);
            match sys::socket_error(self.as_fd())? {
                0 => {}
                // The peer aborted an association that had come up, and may have sent messages
                // before that: `recv` returns them, and then this error
                error @ libc::ECONNRESET => self.set_end(End::Error(error)),
                error => return Err(std::io::Error::from_raw_os_error(error)),
            }
            match status.map(|status| status.state) {
                Ok(
                    ConnState::Empty
                    | ConnState::Closed
                    | ConnState::CookieWait
                    | ConnState::CookieEchoed,
                ) => guard.clear_ready(),
                // It is up, or it is gone without an error: it was up, and was shut down
                Ok(_) | Err(_) => {
                    self.came_up();
                    return Ok(self);
                }
            }
        }
    }

    // The async calls wait with `async_io`, not with their `poll_` twin in a `poll_fn`: the
    // readiness that a poll waits for keeps one waker, and of two tasks that wait at once one
    // would never wake.
    pub(crate) async fn accept(&self) -> std::io::Result<(Self, SocketAddr)> {
        self.require_style(SocketToAssociation::OneToOne, "accept")?;
        let accepted = |fd: &OwnedFd| sys::accept_once(fd.as_fd());
        let (fd, address) = self.io.fd.async_io(Interest::READABLE, accepted).await?;
        Ok((self.accepted(fd)?, address))
    }

    pub(crate) fn poll_accept(
        &self,
        cx: &mut Context<'_>,
    ) -> Poll<std::io::Result<(Self, SocketAddr)>> {
        self.require_style(SocketToAssociation::OneToOne, "accept")?;
        let (fd, address) = loop {
            let mut guard = ready!(self.io.fd.poll_read_ready(cx))?;
            if let Ok(result) = guard.try_io(|inner| sys::accept_once(inner.as_fd())) {
                break result?;
            }
        };
        Poll::Ready(self.accepted(fd).map(|accepted| (accepted, address)))
    }

    fn accepted(&self, fd: OwnedFd) -> std::io::Result<Self> {
        let mut accepted = Self::from_association(fd)?;
        accepted.hears = Mutex::new(*lock(&self.hears));
        accepted.inherit(self)?;
        Ok(accepted)
    }

    // The settings of `parent`, which accepted this association or had it. Linux has given it
    // the subscriptions of `parent`. Before its version 6.19 it does not give it the DSCP, but for
    // that of IPv6 when `parent` is a listener.
    fn inherit(&self, parent: &Self) -> std::io::Result<()> {
        let v6 = sys::socket_domain(self.as_fd())? == libc::AF_INET6;
        let v6 = v6.then_some((libc::IPPROTO_IPV6, libc::IPV6_TCLASS));
        for (level, name) in v6.into_iter().chain([(libc::IPPROTO_IP, libc::IP_TOS)]) {
            // Safety: every value is a valid `c_int`.
            let class: libc::c_int = unsafe { sys::getsockopt(parent.as_fd(), level, name, 0)? };
            if class != 0 {
                sys::setsockopt(self.as_fd(), level, name, &class)?;
            }
        }
        self.set_max_message_size(parent.max_message_size());
        let quiet = parent.quiet_changes.load(Ordering::Acquire);
        self.quiet_changes.store(quiet, Ordering::Release);
        let quiet = parent.quiet_shutdowns.load(Ordering::Acquire);
        self.quiet_shutdowns.store(quiet, Ordering::Release);
        self.came_up();
        Ok(())
    }

    // The association of a one-to-one socket is up.
    fn came_up(&self) {
        let quiet = self.quiet_changes.load(Ordering::Acquire);
        self.quiet_comm_up.store(quiet, Ordering::Release);
    }

    pub(crate) fn peeloff(&self, assoc_id: AssociationId) -> std::io::Result<Self> {
        self.require_style(SocketToAssociation::OneToMany, "peeloff")?;
        let receiving = lock(&self.receiving);
        if receiving
            .partial
            .as_ref()
            .is_some_and(|message| message.belongs_to(assoc_id))
        {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!("association {assoc_id} has a message that is received in part"),
            ));
        }
        // The new socket has the subscriptions that this one has now
        let hears = lock(&self.hears);
        // Linux ends the association if it finds no descriptor for the new socket: this fails before
        drop(self.as_fd().try_clone_to_owned()?);
        let peeled = sys::sctp_peeloff_internal(self.as_fd(), assoc_id).map_err(|error| {
            // Linux's answer for an association that the endpoint does not have
            if error.raw_os_error() == Some(libc::EINVAL) {
                std::io::Error::new(
                    std::io::ErrorKind::NotFound,
                    format!("unknown association {assoc_id}"),
                )
            } else {
                error
            }
        })?;
        let mut peeled = Self::from_association(peeled)?;
        peeled.tells_shutdown = false;
        peeled.hears = Mutex::new(*hears);
        peeled.inherit(self)?;
        drop(hears);
        if peeled.hear_of_the_end()? && peeled.association_is_gone() {
            // Its end came before the subscription: `recv` does not wait for it
            peeled.end_reads();
        }
        // The sends to the association that wait have none on this socket any more
        self.io.wake_senders();
        Ok(peeled)
    }

    // The next message or notification. `None` is the end of an association that was shut
    // down, which a one-to-one socket alone has.
    pub(crate) async fn recv(&self) -> Received {
        if let Some(received) = self.without_the_kernel(|| self.try_recv()) {
            return received;
        }
        let interest = Interest::READABLE | Interest::ERROR;
        self.io.fd.async_io(interest, |_| self.try_recv()).await
    }

    // `recv` as a poll: it waits for the socket to be readable, which the end of an
    // association of a one-to-one socket makes it, through its association changes.
    pub(crate) fn poll_recv(&self, cx: &mut Context<'_>) -> Poll<Received> {
        if let Some(received) = self.without_the_kernel(|| self.try_recv()) {
            return Poll::Ready(received);
        }
        self.poll_recv_with(cx, || self.try_recv())
    }

    // Up to `limit` messages and notifications, appended to `out`, waiting for the first:
    // those that one batch of reads makes whole. 0 is the end of the association of a
    // one-to-one socket that was shut down, as `None` is for `recv`.
    pub(crate) async fn recv_many(
        &self,
        out: &mut Vec<NotificationOrData>,
        limit: usize,
    ) -> std::io::Result<usize> {
        if limit == 0 {
            return Ok(0);
        }
        if let Some(received) = self.without_the_kernel(|| self.try_recv_many(out, limit)) {
            return received;
        }
        let interest = Interest::READABLE | Interest::ERROR;
        let received = |_: &_| self.try_recv_many(out, limit);
        self.io.fd.async_io(interest, received).await
    }

    pub(crate) fn poll_recv_many(
        &self,
        cx: &mut Context<'_>,
        out: &mut Vec<NotificationOrData>,
        limit: usize,
    ) -> Poll<std::io::Result<usize>> {
        if limit == 0 {
            return Poll::Ready(Ok(0));
        }
        if let Some(received) = self.without_the_kernel(|| self.try_recv_many(out, limit)) {
            return Poll::Ready(received);
        }
        self.poll_recv_with(cx, || self.try_recv_many(out, limit))
    }

    // What a read gives whether or not the kernel says that the socket is readable: what was
    // read before, and the end once it is known.
    fn without_the_kernel<R>(
        &self,
        read: impl FnOnce() -> std::io::Result<R>,
    ) -> Option<std::io::Result<R>> {
        if !self.has_pending.load(Ordering::Acquire) && self.ends.recv().is_none() {
            return None;
        }
        unless_it_blocks(read())
    }

    fn poll_recv_with<R>(
        &self,
        cx: &mut Context<'_>,
        mut read: impl FnMut() -> std::io::Result<R>,
    ) -> Poll<std::io::Result<R>> {
        loop {
            let mut guard = ready!(self.io.fd.poll_read_ready(cx))?;
            if let Ok(received) = guard.try_io(|_| read()) {
                return Poll::Ready(received);
            }
        }
    }

    // `recv` without waiting: `WouldBlock` when there is nothing yet.
    fn try_recv(&self) -> Received {
        let mut receiving = lock(&self.receiving);
        if let Some(received) = self.take_pending(&mut receiving) {
            return received;
        }
        loop {
            let received = self.read(&mut receiving.partial);
            if let Some(received) = self.note_received(received) {
                return received;
            }
        }
    }

    // The next message or notification that the kernel holds.
    fn read(&self, partial: &mut Option<PartialMessage>) -> Received {
        receive::receive_message(partial, self.max_message_size(), |buffer| {
            sys::sctp_recvmsg_once(self.as_fd(), buffer)
        })
    }

    fn take_pending(&self, receiving: &mut Receiving) -> Option<Received> {
        let received = receiving.pending.pop_front()?;
        self.has_pending
            .store(!receiving.pending.is_empty(), Ordering::Release);
        Some(received)
    }

    fn leave_pending(&self, receiving: &mut Receiving, received: Received) {
        receiving.pending.push_back(received);
        self.has_pending.store(true, Ordering::Release);
    }

    // `recv_many` without waiting.
    fn try_recv_many(
        &self,
        out: &mut Vec<NotificationOrData>,
        limit: usize,
    ) -> std::io::Result<usize> {
        let mut receiving = lock(&self.receiving);
        let mut results = RESULTS.take();
        let received = loop {
            // What is pending has one item at most in a batch
            if let Some(received) = self.take_pending(&mut receiving) {
                break received.map(|received| {
                    let count = usize::from(received.is_some());
                    out.extend(received);
                    count
                });
            }
            if let Err(error) = self.read_batch(&mut receiving.partial, limit, &mut results) {
                // `recvmmsg` gives the error of an association that has ended once, and before
                // what had arrived: that is read first, up to the end of the stream
                if self.note_error(&error) {
                    continue;
                }
                break self.or_the_end(Err(error)).map(|_| 0);
            }
            let mut delivered = 0;
            for result in results.drain(..) {
                let is_end = matches!(result, Ok(None));
                match self.note_received(result) {
                    Some(Ok(Some(received))) => {
                        out.push(received);
                        delivered += 1;
                    }
                    // An error or the end, which a call of its own returns
                    Some(received) => self.leave_pending(&mut receiving, received),
                    None => {}
                }
                if is_end {
                    // The kernel gives it again for the rest of the batch
                    break;
                }
            }
            if delivered > 0 {
                break Ok(delivered);
            }
        };
        // The vector stays for the next batch
        RESULTS.set(results);
        received
    }

    // The messages and notifications that one batch of reads makes whole. `WouldBlock` when
    // the kernel has nothing.
    fn read_batch(
        &self,
        partial: &mut Option<PartialMessage>,
        limit: usize,
        results: &mut Vec<Received>,
    ) -> std::io::Result<()> {
        SLOTS.with_borrow_mut(|slots| {
            let slots = slots.get_or_insert_with(sys::Slots::new);
            match sys::sctp_recvmmsg_once(self.as_fd(), slots, limit) {
                Ok(_) => {}
                Err(error) if error.kind() == std::io::ErrorKind::Interrupted => return Ok(()),
                Err(error) => return Err(error),
            }
            let slots = &*slots;
            receive::receive_batch(
                partial,
                self.max_message_size(),
                slots
                    .pieces()
                    .iter()
                    .enumerate()
                    .map(|(index, piece)| (slots.octets(index, piece), piece)),
                results,
            );
            Ok(())
        })
    }

    // Send a prefix of `messages`, waiting for the socket to take the first: how many it took.
    // The messages of an association that follow one another are sent with `MSG_MORE` but
    // their last, for the kernel to put their DATA chunks in fewer packets.
    pub(crate) fn poll_send_many(
        &self,
        cx: &mut Context<'_>,
        messages: &[impl Outgoing],
    ) -> Poll<std::io::Result<usize>> {
        if messages.is_empty() {
            return Poll::Ready(Ok(0));
        }
        check_not_empty(messages)?;
        let (assoc_id, ..) = messages[0].parts();
        self.poll_send_with(cx, assoc_id, || self.try_send_many(messages))
    }

    pub(crate) async fn send_many(&self, messages: &[impl Outgoing]) -> std::io::Result<usize> {
        if messages.is_empty() {
            return Ok(0);
        }
        check_not_empty(messages)?;
        let (assoc_id, ..) = messages[0].parts();
        self.send_with(assoc_id, || self.try_send_many(messages))
            .await
    }

    // Calls `attempt`, which sends to `assoc_id` without waiting, until the socket takes the
    // message.
    async fn send_with<R>(
        &self,
        assoc_id: AssociationId,
        attempt: impl Fn() -> std::io::Result<R>,
    ) -> std::io::Result<R> {
        let blocked = AtomicU64::new(0);
        let attempt = || {
            blocked.store(self.io.count(), Ordering::Relaxed);
            self.ends.send().map_or_else(&attempt, Err)
        };
        // An abort is an error of the socket, which does not make it writable
        let interest = Interest::WRITABLE | Interest::ERROR;
        let mut sent = pin!(self.io.fd.async_io(interest, |_| attempt()));
        let mut wait = Wait::default();
        poll_fn(|cx| match sent.as_mut().poll(cx) {
            Poll::Pending => self.poll_not_writable(cx, &mut wait, assoc_id, &blocked, attempt),
            sent => sent,
        })
        .await
    }

    // `send_with` as a poll.
    fn poll_send_with<R>(
        &self,
        cx: &mut Context<'_>,
        assoc_id: AssociationId,
        attempt: impl Fn() -> std::io::Result<R>,
    ) -> Poll<std::io::Result<R>> {
        let blocked = AtomicU64::new(0);
        let attempt = || {
            blocked.store(self.io.count(), Ordering::Relaxed);
            self.ends.send().map_or_else(&attempt, Err)
        };
        let mut wait = lock(&self.polled_wait);
        while let Poll::Ready(guard) = self.io.fd.poll_write_ready(cx) {
            if let Ok(sent) = guard?.try_io(|_| attempt()) {
                *wait = Wait::default();
                return Poll::Ready(sent);
            }
        }
        let sent = self.poll_not_writable(cx, &mut wait, assoc_id, &blocked, attempt);
        if sent.is_ready() {
            *wait = Wait::default();
        }
        sent
    }

    // The part of a send that waits while the socket is not writable. The caller has polled
    // for it to be. Linux does not say that it is writable at the end of each association, so
    // `attempt` is called at each change that `Io` tells. `attempt` puts the count of the
    // changes before it in `blocked`, which is 0 if the caller did not call it.
    fn poll_not_writable<R>(
        &self,
        cx: &mut Context<'_>,
        wait: &mut Wait,
        assoc_id: AssociationId,
        blocked: &AtomicU64,
        attempt: impl Fn() -> std::io::Result<R>,
    ) -> Poll<std::io::Result<R>> {
        // At a full buffer Linux says nothing of a shutdown to the send itself. If it does not
        // close the read side either, the send asks each time that it finds no room: Linux
        // gives the notification of the shutdown later while a long message of another peer
        // arrives in parts, and a send that begins to wait must not depend on it
        let mut count = blocked.swap(0, Ordering::Relaxed);
        let mut asks = !self.tells_shutdown && count != 0;
        loop {
            // The task has had its turn, or the socket has become writable: it is woken
            if self.io.is_writable(cx) {
                return Poll::Pending;
            }
            // A socket that has not been tried yet may have room, for example a new one
            let again = if count == 0 && !wait.has_begun() {
                true
            } else {
                self.hear_of_changes();
                match wait.poll(&self.io, self.tells_shutdown, cx) {
                    Waited::Begins => count != self.io.count(),
                    Waited::GoesOn => false,
                    Waited::Ends => true,
                }
            };
            if again {
                if let Some(sent) = unless_it_blocks(attempt()) {
                    return Poll::Ready(sent);
                }
                count = blocked.swap(0, Ordering::Relaxed);
                asks = true;
            }
            if std::mem::take(&mut asks) && self.is_shutting_down(assoc_id) {
                return Poll::Ready(Err(std::io::Error::from_raw_os_error(libc::EPIPE)));
            }
            if !again {
                return Poll::Pending;
            }
        }
    }

    fn is_shutting_down(&self, assoc_id: AssociationId) -> bool {
        sys::sctp_get_status_internal(self.as_fd(), assoc_id).is_ok_and(|status| {
            matches!(
                status.state,
                ConnState::ShutdownPending
                    | ConnState::ShutdownSent
                    | ConnState::ShutdownReceived
                    | ConnState::ShutdownAckSent
            )
        })
    }

    // One batch of sends.
    fn try_send_many(&self, messages: &[impl Outgoing]) -> std::io::Result<usize> {
        let (assoc_id, first, options) = messages[0].parts();
        self.send_batch_once(self.as_fd(), messages)
            .map_err(|error| self.send_error(error, assoc_id, first.len(), options))
    }

    // The error of a send of `octets` octets.
    fn send_error(
        &self,
        error: std::io::Error,
        assoc_id: AssociationId,
        octets: usize,
        options: SendOptions,
    ) -> std::io::Error {
        if error.kind() == std::io::ErrorKind::WouldBlock {
            return error;
        }
        if self.ends.send().is_none() && self.association_is_gone() {
            // Linux gave its end to another call, if to any
            let mut receiving = lock(&self.receiving);
            self.settle(|| self.read_to_the_end(&mut receiving));
        }
        if let Some(end) = self.ends.send() {
            return end;
        }
        if let Some(stream) = self.stream_out_of_range(&error, assoc_id, options) {
            return stream;
        }
        match error.raw_os_error() {
            Some(libc::EMSGSIZE) => self.too_long(octets),
            // The association is shutting down: a send a moment later gives `EPIPE`.
            Some(libc::ESHUTDOWN) => std::io::Error::from_raw_os_error(libc::EPIPE),
            _ => error,
        }
    }

    // One prefix of `messages` sent without waiting, in runs of one flag each: `WouldBlock`
    // when the socket takes none, and how many it took otherwise.
    //
    // The kernel holds back the DATA chunks of an association that a send with `MSG_MORE`
    // left, until a send without it, or until they fill a packet: one of 64 KiB on loopback.
    // Nothing else sends them, not even the acknowledgement of all that went before. So a
    // message goes with the flag only when the kernel is sure to take the next, which goes
    // to the same association: the send buffer has room for both, as `SO_MEMINFO` counts it,
    // and the next goes to a stream that the association has. The last message that a batch
    // sends then has no flag. Nothing that it took is held back after it, unless the system
    // runs out of memory for SCTP in the middle of it.
    fn send_batch_once(
        &self,
        fd: BorrowedFd<'_>,
        messages: &[impl Outgoing],
    ) -> std::io::Result<usize> {
        let _sending = lock(&self.sending);
        // `sendmmsg` takes no more, and the last one that it takes must go without `MSG_MORE`
        let messages = &messages[..messages.len().min(1024)];
        self.noted(FLAGS.with_borrow_mut(|flags| Self::send_flagged(fd, messages, flags)))
    }

    // `send_batch_once`, with a vector of the thread for the flags.
    fn send_flagged(
        fd: BorrowedFd<'_>,
        messages: &[impl Outgoing],
        flags: &mut Vec<bool>,
    ) -> std::io::Result<usize> {
        let bundling = messages.len() > 1;
        let (size, free) = if bundling {
            sys::send_buffer(fd).unwrap_or((0, 0))
        } else {
            (0, 0)
        };
        flags.clear();
        // What the messages so far take of the send buffer, at most
        let mut used = 0_usize;
        // The streams of the association of the message, below this one, that it has: those
        // of the messages of the association that come before, or all of them once its
        // status was asked for
        let mut streams = 0_u32;
        let mut asked = false;
        let mut previous = None;
        for (index, message) in messages.iter().enumerate() {
            let (assoc_id, payload, options) = message.parts();
            used = used.saturating_add(queued_at_most(payload.len()));
            if previous.is_some_and(|previous| previous != assoc_id) {
                (streams, asked) = (0, false);
            }
            previous = Some(assoc_id);
            streams = streams.max(u32::from(options.stream_id) + 1);
            let Some(next) =
                messages
                    .get(index + 1)
                    .map(Outgoing::parts)
                    .filter(|(next, payload, _)| {
                        bundling
                            && *next == assoc_id
                            && payload.len() <= size
                            && used.saturating_add(queued_at_most(payload.len())) <= free
                    })
            else {
                flags.push(false);
                continue;
            };
            let next = next.2.stream_id;
            if u32::from(next) >= streams && !asked {
                asked = true;
                if let Ok(status) = sys::sctp_get_status_internal(fd, assoc_id) {
                    streams = streams.max(u32::from(status.outstreams));
                }
            }
            flags.push(u32::from(next) < streams);
        }
        let mut sent = 0;
        while sent < messages.len() {
            let flag = flags[sent];
            let run = flags[sent..]
                .iter()
                .take_while(|more| **more == flag)
                .count();
            match sys::sctp_sendmmsg_once(fd, &messages[sent..sent + run], flag) {
                Ok(count) => {
                    sent += count;
                    if count < run {
                        return Ok(sent);
                    }
                }
                // The next call has the error again, on the message that this one did not
                // send
                Err(error) => return if sent > 0 { Ok(sent) } else { Err(error) },
            }
        }
        Ok(sent)
    }

    // What the caller gets of `received`, which a read gave that still holds `receiving`:
    // nothing of a notification that the caller has not subscribed to, and the end once the
    // kernel holds nothing more. Linux tells the end once, to one call: it is recorded here.
    fn note_received(&self, received: Received) -> Option<Received> {
        match &received {
            Ok(Some(NotificationOrData::Notification(notification))) => {
                let quiet = self.quiet(notification);
                match self.end_of(notification) {
                    Some(end) if self.style == SocketToAssociation::OneToOne => {
                        self.settle(|| end);
                    }
                    // The sends that wait to go to that association
                    Some(_) => self.io.wake_senders(),
                    None if matches!(notification, Notification::Shutdown(_)) => {
                        self.io.wake_senders();
                    }
                    None => {}
                }
                return (!quiet).then_some(received);
            }
            Ok(Some(NotificationOrData::Data(_))) => return Some(received),
            // A message longer than the limit was discarded: the caller is told
            Err(error) if error.kind() == std::io::ErrorKind::InvalidData => return Some(received),
            Err(error) => {
                self.note_error(error);
            }
            // The peer shut the association down, unless this side has shut it down for
            // reading, or the end has been told
            Ok(None) => {
                if self.style == SocketToAssociation::OneToOne && self.ends.recv().is_none() {
                    self.settle(|| End::ShutDown);
                }
            }
        }
        Some(self.or_the_end(received))
    }

    // The end that `notification` tells. When the peer restarts, Linux throws away the messages
    // that the peer had not acknowledged, and the association goes on: `close`, which returns
    // `Ok` when the peer has them all, fails then.
    fn end_of(&self, notification: &Notification) -> Option<End> {
        match notification {
            Notification::AssociationChange(change)
                if change.state == AssocChangeState::Restart
                    && self.closes.load(Ordering::Acquire) =>
            {
                Some(End::Error(libc::ECONNRESET))
            }
            _ => End::of_notification(notification),
        }
    }

    // `close` begins: a restart of the peer that a call reads from now on ends the association.
    pub(crate) fn closes(&self) {
        self.closes.store(true, Ordering::Release);
    }

    // What the socket holds, before `close` begins. Not more than 64 batches: the peer may go on
    // sending.
    pub(crate) fn unread(&self) -> Vec<NotificationOrData> {
        let mut unread = Vec::new();
        for _ in 0..64 {
            match self.try_recv_many(&mut unread, usize::MAX) {
                Ok(1..) => {}
                // A message over the limit, which was discarded
                Err(error) if error.kind() == std::io::ErrorKind::InvalidData => {}
                // The next call says the end again
                Ok(0) | Err(_) => break,
            }
        }
        unread
    }

    // The end once it is known, for `received` of a kernel that holds nothing more.
    fn or_the_end(&self, received: Received) -> Received {
        match self.ends.recv() {
            Some(end) => end.map(|()| None),
            None => received,
        }
    }

    // Records the end of the association of a one-to-one socket when Linux tells it to a call
    // that fails with `error`. The call still holds `receiving` or `sending`: another call
    // that finds the association gone, without the error, waits for this one in `settle`.
    // Whether `error` told the end.
    fn note_error(&self, error: &std::io::Error) -> bool {
        if self.style == SocketToAssociation::OneToOne
            && let Some(end) = error.raw_os_error().and_then(End::of_error)
            && self.association_is_gone()
        {
            self.set_end(end);
            return true;
        }
        false
    }

    // `result` of a send that still holds `sending`, once its error is noted.
    fn noted<R>(&self, result: std::io::Result<R>) -> std::io::Result<R> {
        if let Err(error) = &result {
            self.note_error(error);
        }
        result
    }

    // Whether a one-to-one socket has no association any more.
    fn association_is_gone(&self) -> bool {
        self.style == SocketToAssociation::OneToOne
            && sys::sctp_get_status_internal(self.as_fd(), 0)
                .is_err_and(|status| status.raw_os_error() == Some(libc::EINVAL))
    }

    // Waits until the association is gone. Its error if it was aborted or lost, or if the peer
    // restarted, whatever `recv` has returned: the peer may lack messages that this side sent.
    pub(crate) async fn wait_until_gone(&self) -> std::io::Result<()> {
        // Linux tells a socket that both sides have shut down nothing more
        while !self.association_is_gone() && self.ends.association_error().is_none() {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        let mut receiving = lock(&self.receiving);
        self.settle(|| self.read_to_the_end(&mut receiving));
        self.ends.association_error().map_or(Ok(()), Err)
    }

    // Records the end of the association when a call has found it gone and Linux has not told
    // it how. The caller holds `receiving`, so that no other call is about to record the end.
    // `otherwise` is the end if Linux has told no call. An association that a peer had shut
    // down may be aborted later: its error is read also then.
    fn settle(&self, otherwise: impl FnOnce() -> End) {
        let _sending = lock(&self.sending);
        let error = sys::socket_error(self.as_fd()).unwrap_or(0);
        if let Some(end) = End::of_error(error) {
            self.set_end(end);
        } else if !self.ends.association_has_ended() {
            self.set_end(otherwise());
        }
    }

    // How the association ended, as its last notification tells it, for a send that Linux did
    // not tell: the association ended before it was accepted. What the kernel holds before
    // that notification is left for `recv`.
    fn read_to_the_end(&self, receiving: &mut Receiving) -> End {
        loop {
            let received = self.read(&mut receiving.partial);
            match &received {
                Ok(Some(NotificationOrData::Notification(notification))) => {
                    let end = self.end_of(notification);
                    if !self.quiet(notification) {
                        self.leave_pending(receiving, received);
                    }
                    if let Some(end) = end {
                        return end;
                    }
                }
                Ok(Some(NotificationOrData::Data(_))) => self.leave_pending(receiving, received),
                Err(error) if error.kind() == std::io::ErrorKind::InvalidData => {
                    self.leave_pending(receiving, received);
                }
                // The kernel holds nothing more, and no notification told the end
                Ok(None) | Err(_) => return End::ShutDown,
            }
        }
    }

    fn set_end(&self, end: End) {
        if self.ends.set(end) {
            self.end_reads();
        }
        self.io.wake_senders();
    }

    // Nothing more arrives, so nothing would wake the tasks that wait in `recv`. Shutting the
    // read side down does: the socket is then readable for good, and gives the end of the
    // stream after what it holds. It fails with `ENOTCONN` on a socket without an
    // association, after it has done that.
    fn end_reads(&self) {
        let _ = sys::shutdown_internal(self.as_fd(), std::net::Shutdown::Read);
    }

    // Linux says that a shutdown for writing is complete in an association change alone,
    // which a one-to-one socket has subscribed from its beginning.
    pub(crate) fn shutdown(&self, how: std::net::Shutdown) -> std::io::Result<()> {
        // Before the kernel does it: a send that waits for room must not wait for a peer that
        // does not read
        self.ends.shut_down(how);
        self.io.wake_senders();
        if how != std::net::Shutdown::Read {
            // Linux sends the peer nothing for `shutdown` of a socket that `peeloff` gave,
            // and refuses this flag on every other socket of one association
            let _ = self.send_control(crate::consts::SCTP_EOF, 0, &[]);
        }
        sys::shutdown_internal(self.as_fd(), how)
    }

    // Sends the peer of `assoc_id` no message but `flag`: `SCTP_EOF` shuts the association down,
    // and `SCTP_ABORT` aborts it for `reason`.
    pub(crate) fn send_control(
        &self,
        flag: u16,
        assoc_id: AssociationId,
        reason: &[u8],
    ) -> std::io::Result<()> {
        let info = SndInfoWire::control(flag, assoc_id);
        {
            let _sending = lock(&self.sending);
            self.noted(sys::sctp_sendmsg_once(self.as_fd(), None, reason, info))?;
        }
        // The sends to the association that wait fail now
        self.io.wake_senders();
        Ok(())
    }

    pub(crate) fn subscribe_events(&self, events: &[Event], on: bool) -> std::io::Result<()> {
        // Those of the crate stay subscribed, and are no longer passed on
        let hears = lock(&self.hears);
        let stays = |event: &&Event| !on && *hears && self.own_events().contains(event);
        let changed: Vec<Event> = events.iter().filter(|e| !stays(e)).copied().collect();
        // Before the subscription, or a task that receives now would not pass the first one on
        for event in events {
            self.pass_on(*event, on);
        }
        sys::sctp_subscribe_events_internal(self.as_fd(), &changed, on)
    }

    // Sends `payload` with `options`, to `to` or to association `assoc_id`, which a one-to-one
    // socket ignores.
    pub(crate) async fn send(
        &self,
        to: Option<SocketAddr>,
        assoc_id: AssociationId,
        payload: &[u8],
        options: SendOptions,
    ) -> std::io::Result<()> {
        check_not_empty(&[(payload, options)])?;
        self.send_with(assoc_id, || self.try_send(to, assoc_id, payload, options))
            .await
    }

    pub(crate) fn poll_send(
        &self,
        cx: &mut Context<'_>,
        to: Option<SocketAddr>,
        assoc_id: AssociationId,
        payload: &[u8],
        options: SendOptions,
    ) -> Poll<std::io::Result<()>> {
        check_not_empty(&[(payload, options)])?;
        self.poll_send_with(cx, assoc_id, || {
            self.try_send(to, assoc_id, payload, options)
        })
    }

    // One send.
    fn try_send(
        &self,
        to: Option<SocketAddr>,
        assoc_id: AssociationId,
        payload: &[u8],
        options: SendOptions,
    ) -> std::io::Result<()> {
        let info = SndInfoWire::new(options, assoc_id);
        let sent = {
            let _sending = lock(&self.sending);
            self.noted(sys::sctp_sendmsg_once(self.as_fd(), to, payload, info))
        };
        sent.map_err(|error| self.send_error(error, assoc_id, payload.len(), options))
    }
}

impl SocketCore {
    // The text for `EMSGSIZE`: a message longer than the send buffer.
    fn too_long(&self, octets: usize) -> std::io::Error {
        let buffer = crate::SocketOptions { core: self }
            .send_buffer_size()
            .map(|size| format!("expected at most {size} octets (SO_SNDBUF), "))
            .unwrap_or_default();
        std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!("message too long: {buffer}found {octets}"),
        )
    }

    // The text for `EINVAL`: a send on a stream that the association does not have.
    fn stream_out_of_range(
        &self,
        error: &std::io::Error,
        assoc_id: AssociationId,
        options: SendOptions,
    ) -> Option<std::io::Error> {
        if error.raw_os_error() != Some(libc::EINVAL) {
            return None;
        }
        let status = sys::sctp_get_status_internal(self.as_fd(), assoc_id).ok()?;
        let stream = options.stream_id;
        (stream >= status.outstreams).then(|| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!(
                    "invalid stream: expected 0 to {}, found {stream}",
                    status.outstreams.saturating_sub(1)
                ),
            )
        })
    }
}

impl AsFd for SocketCore {
    fn as_fd(&self) -> BorrowedFd<'_> {
        self.io.fd.as_fd()
    }
}

impl AsRawFd for SocketCore {
    fn as_raw_fd(&self) -> RawFd {
        self.io.fd.as_raw_fd()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::internal::RcvInfoWire;

    /// A message in assembly of an association, or a notification, which may be of any,
    /// keeps the association from being peeled off.
    #[tokio::test]
    async fn peeloff_rejects_partial_record_ownership_before_touching_the_kernel() {
        for notification in [false, true] {
            let core = SocketCore::new(libc::AF_INET, SocketToAssociation::OneToMany).unwrap();
            let mut partial = None;
            let mut reads = 0;
            let error = receive::receive_message(&mut partial, 100, |buffer| {
                reads += 1;
                assert!(reads <= 2, "a read that would block is tried again");
                if reads == 2 {
                    return Err(std::io::ErrorKind::WouldBlock.into());
                }
                buffer[..7].copy_from_slice(b"partial");
                Ok(receive::Piece {
                    len: 7,
                    notification,
                    end_of_record: false,
                    info: RcvInfoWire {
                        assoc_id: if notification { 0 } else { 7 },
                        ..Default::default()
                    },
                    from: None,
                })
            })
            .unwrap_err();
            assert_eq!(error.kind(), std::io::ErrorKind::WouldBlock);
            core.receiving.lock().unwrap().partial = partial;
            let error = core.peeloff(7).unwrap_err();
            assert_eq!(error.kind(), std::io::ErrorKind::InvalidInput);
            assert_eq!(error.raw_os_error(), None, "peeloff reached the kernel");
            assert!(core.receiving.lock().unwrap().partial.is_some());
            if !notification {
                // The kernel's `EINVAL`, said in words: the endpoint has no association 8
                let error = core.peeloff(8).unwrap_err();
                assert_eq!(error.kind(), std::io::ErrorKind::NotFound);
                assert!(core.receiving.lock().unwrap().partial.is_some());
            }
        }
    }

    /// A send that finds no room waits after one attempt. It tries again if something changed
    /// between this attempt and the wait.
    #[tokio::test]
    async fn a_send_that_waits_tries_once() {
        for changes in [false, true] {
            let (listener, address) = listening(SocketToAssociation::OneToOne);
            let core = SocketCore::new(libc::AF_INET, SocketToAssociation::OneToOne).unwrap();
            let core = core.connect(&[address]).await.unwrap();
            let _peer = listener.accept().await.unwrap();
            let attempts = AtomicUsize::new(0);
            let attempt = || {
                if attempts.fetch_add(1, Ordering::Relaxed) == 0 && changes {
                    core.io.wake_senders();
                }
                Err::<(), _>(std::io::ErrorKind::WouldBlock.into())
            };
            let blocked = async {
                core.io.fd.writable().await.unwrap().retain_ready();
                let mut one = std::pin::pin!(core.send_with(0, attempt));
                std::future::poll_fn(|cx| {
                    assert!(one.as_mut().poll(cx).is_pending());
                    Poll::Ready(())
                })
                .await;
            };
            blocked.await;
            assert_eq!(attempts.load(Ordering::Relaxed), 1 + usize::from(changes));
        }
    }

    /// A socket of `style` bound to an address of the loopback interface, which listens.
    fn listening(style: SocketToAssociation) -> (SocketCore, SocketAddr) {
        let core = SocketCore::new(libc::AF_INET, style).unwrap();
        let any_port = "127.0.0.1:0".parse().unwrap();
        sys::sctp_bindx_internal(core.as_fd(), &[any_port], crate::BindxFlags::Add).unwrap();
        sys::sctp_listen_internal(core.as_fd(), 4).unwrap();
        let address = sys::local_addr(core.as_fd()).unwrap();
        (core, address)
    }

    /// A peer of `address`, which has sent it `message`.
    async fn peer_that_sent(address: SocketAddr, message: &[u8]) -> crate::ConnectedSocket {
        let peer = crate::Socket::new_v4(SocketToAssociation::OneToOne).unwrap();
        let peer = peer.connect(address).await.unwrap();
        peer.send(message, crate::SendOptions::new()).await.unwrap();
        peer
    }

    /// A send that reads up to the end stops where the kernel holds nothing more, and leaves the
    /// messages for `recv`.
    #[test]
    fn reading_to_the_end_leaves_the_messages() {
        crate::bounded(|| async {
            let (listener, address) = listening(SocketToAssociation::OneToOne);
            let _peer = peer_that_sent(address, b"one").await;
            let (core, _) = listener.accept().await.unwrap();
            core.io.fd.readable().await.unwrap().retain_ready();
            let end = core.read_to_the_end(&mut lock(&core.receiving));
            assert_eq!(end, End::ShutDown);
            let received = core.recv().await.unwrap().unwrap();
            let NotificationOrData::Data(message) = received else {
                panic!("{received:?}");
            };
            assert_eq!(message.payload, b"one");
        });
    }

    /// What an earlier call has read is returned at once, although the kernel holds nothing. Another
    /// task may have found the socket empty meanwhile, after which Tokio waits for more.
    #[test]
    fn what_was_read_before_does_not_wait_for_the_kernel() {
        crate::bounded(|| async {
            let (listener, address) = listening(SocketToAssociation::OneToOne);
            let _peer = peer_that_sent(address, b"one").await;
            let (core, _) = listener.accept().await.unwrap();
            assert!(core.recv().await.unwrap().is_some());
            let discarded = || {
                let error = std::io::ErrorKind::InvalidData.into();
                core.leave_pending(&mut lock(&core.receiving), Err(error));
            };
            // The socket is empty, and Tokio knows it
            poll_fn(|cx| {
                assert!(core.poll_recv(cx).is_pending());
                Poll::Ready(())
            })
            .await;
            let mut out = Vec::new();
            // Two are left, and each call takes one
            discarded();
            for call in 0..5 {
                if call < 4 {
                    discarded();
                }
                let error = match call {
                    0 => core.recv().await.unwrap_err(),
                    1 => poll_fn(|cx| core.poll_recv(cx)).await.unwrap_err(),
                    2 => core.recv_many(&mut out, 9).await.unwrap_err(),
                    _ => poll_fn(|cx| core.poll_recv_many(cx, &mut out, 9))
                        .await
                        .unwrap_err(),
                };
                assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);
            }
        });
    }

    /// A socket of one association keeps its association changes subscribed when the caller
    /// unsubscribes them: it learns of the end of its association through them.
    #[tokio::test]
    async fn a_socket_of_one_association_keeps_its_association_changes() {
        let core = SocketCore::new(libc::AF_INET, SocketToAssociation::OneToOne).unwrap();
        core.subscribe_events(&[Event::Association], false).unwrap();
        assert!(sys::sctp_event_subscribed_internal(core.as_fd(), Event::Association).unwrap());
        assert!(
            core.quiet(&Notification::AssociationChange(crate::AssociationChange {
                state: AssocChangeState::CommLost,
                cause: 0,
                outbound_streams: 0,
                inbound_streams: 0,
                assoc_id: 0,
                info: Vec::new(),
            }))
        );
    }

    /// The message before one that the kernel refuses is sent without `MSG_MORE`: nothing is
    /// held back. A batch that sends nothing would loop for ever, so the test is bounded.
    #[test]
    fn a_message_before_one_to_a_stream_that_the_association_lacks_is_not_held() {
        crate::bounded(|| async {
            let (_listener, address) = listening(SocketToAssociation::OneToOne);
            let peer = peer_that_sent(address, b"before").await;
            let streams = peer.status().unwrap().outstreams;
            let messages = [
                (&b"first"[..], crate::SendOptions::new()),
                (b"second", crate::SendOptions::new().stream(1)),
                (b"refused", crate::SendOptions::new().stream(streams)),
            ];
            let mut flags = Vec::new();
            let sent = SocketCore::send_flagged(peer.as_fd(), &messages, &mut flags);
            assert_eq!(sent.unwrap(), 2);
            assert_eq!(flags, [true, false, false]);
        });
    }

    /// Linux tells one call how the association ended. Another call that finds it gone before
    /// that one has recorded it waits, and returns the same end.
    #[test]
    fn a_call_waits_for_the_one_that_linux_has_told_the_end() {
        crate::bounded(|| async {
            for told_to_a_send in [true, false] {
                let (listener, address) = listening(SocketToAssociation::OneToOne);
                let peer = peer_that_sent(address, b"last").await;
                let (core, _) = listener.accept().await.unwrap();
                peer.abort(b"").unwrap();
                while !core.association_is_gone() {
                    tokio::time::sleep(std::time::Duration::from_millis(1)).await;
                }
                std::thread::scope(|scope| {
                    // The call that Linux told: it holds its lock until it has recorded the end
                    let sending = told_to_a_send.then(|| lock(&core.sending));
                    let receiving = (!told_to_a_send).then(|| lock(&core.receiving));
                    assert_eq!(sys::socket_error(core.as_fd()).unwrap(), libc::ECONNRESET);
                    let other = scope.spawn(|| {
                        if told_to_a_send {
                            assert!(matches!(core.try_recv(), Ok(Some(_))));
                            return core.try_recv().map(|_| ());
                        }
                        let options = crate::SendOptions::new();
                        core.try_send(None, 0, b"late", options)
                    });
                    std::thread::sleep(std::time::Duration::from_millis(20));
                    assert!(!other.is_finished());
                    // Another error than that of the notification says where the end comes from
                    core.note_error(&std::io::Error::from_raw_os_error(libc::ETIMEDOUT));
                    drop((sending, receiving));
                    let error = other.join().unwrap().unwrap_err();
                    assert_eq!(error.raw_os_error(), Some(libc::ETIMEDOUT));
                });
            }
        });
    }

    fn does_not_block_and_closes_on_exec(fd: BorrowedFd<'_>) {
        // Safety: `fcntl` only reads the flags of the descriptor.
        let (descriptor, status) = unsafe {
            (
                libc::fcntl(fd.as_raw_fd(), libc::F_GETFD),
                libc::fcntl(fd.as_raw_fd(), libc::F_GETFL),
            )
        };
        assert!(descriptor & libc::FD_CLOEXEC != 0, "not closed on exec");
        assert!(status & libc::O_NONBLOCK != 0, "blocking");
    }

    /// A socket of the crate does not block and is closed on `exec`, and so is one that it
    /// accepts. The unit tests run first: the other tests hang on a socket that blocks.
    #[test]
    fn a_socket_and_the_one_it_accepts_do_not_block() {
        crate::bounded(|| async {
            let (listener, address) = listening(SocketToAssociation::OneToOne);
            does_not_block_and_closes_on_exec(listener.as_fd());
            let _peer = peer_that_sent(address, b"hello").await;
            let (accepted, _) = listener.accept().await.unwrap();
            does_not_block_and_closes_on_exec(accepted.as_fd());
        });
    }

    /// A read says whether it gives a notification or the octets of a message, and whether
    /// they end it: the message of the peer comes after the association change of the
    /// beginning, if any, whole.
    #[test]
    fn a_read_says_what_it_gives_and_where_a_message_ends() {
        crate::bounded(|| async {
            let (listener, address) = listening(SocketToAssociation::OneToOne);
            let _peer = peer_that_sent(address, b"whole").await;
            let (accepted, _) = listener.accept().await.unwrap();
            let mut buffer = vec![0; 1024];
            let mut pieces: Vec<(bool, bool, Vec<u8>)> = Vec::new();
            while pieces.last().is_none_or(|(notification, ..)| *notification) {
                let mut guard = accepted.io.fd.readable().await.unwrap();
                let read = guard.try_io(|fd| sys::sctp_recvmsg_once(fd.as_fd(), &mut buffer));
                if let Ok(piece) = read {
                    let piece = piece.unwrap();
                    let octets = buffer[..piece.len].to_vec();
                    pieces.push((piece.notification, piece.end_of_record, octets));
                }
            }
            let (message, changes) = pieces.split_last().unwrap();
            assert_eq!(message, &(false, true, b"whole".to_vec()));
            for (_, end_of_record, octets) in changes {
                assert!(*end_of_record);
                let change = notifications::notification_from_message(octets);
                assert!(
                    matches!(change, Notification::AssociationChange(_)),
                    "{change:?}"
                );
            }
        });
    }

    /// The sends of an endpoint that wait are tried again when a task receives the shutdown of a
    /// peer, or the end of its association: they may have no descriptor to learn of it.
    #[tokio::test]
    async fn a_received_change_wakes_the_sends_that_wait() {
        let core = SocketCore::new(libc::AF_INET, SocketToAssociation::OneToMany).unwrap();
        let change = |state| {
            Notification::AssociationChange(crate::AssociationChange {
                state,
                cause: 0,
                outbound_streams: 0,
                inbound_streams: 0,
                assoc_id: 7,
                info: Vec::new(),
            })
        };
        for (notification, wakes) in [
            (
                Notification::Shutdown(crate::Shutdown { assoc_id: 7 }),
                true,
            ),
            (change(AssocChangeState::ShutdownComplete), true),
            (change(AssocChangeState::CommUp), false),
        ] {
            let before = core.io.count();
            let message = NotificationOrData::Notification(notification);
            assert!(core.note_received(Ok(Some(message))).is_none());
            assert_eq!(core.io.count() != before, wakes);
        }
    }

    /// A message is no sign of the end: it is passed on, on an endpoint and on a socket of one
    /// association alike.
    #[tokio::test]
    async fn a_message_is_passed_on() {
        for style in [
            SocketToAssociation::OneToMany,
            SocketToAssociation::OneToOne,
        ] {
            let core = SocketCore::new(libc::AF_INET, style).unwrap();
            let message = NotificationOrData::Data(crate::ReceivedData {
                payload: b"message".to_vec(),
                stream: 1,
                ppid: 60,
                assoc_id: 7,
                unordered: false,
                from: None,
            });
            let passed = core.note_received(Ok(Some(message.clone())));
            assert!(
                matches!(&passed, Some(Ok(Some(received))) if *received == message),
                "{passed:?}"
            );
        }
    }
}
