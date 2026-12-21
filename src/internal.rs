//! One registered descriptor and its record state, shared by the public socket roles.
use crate::types::internal::SndInfoWire;
use crate::{
    AssocChangeState, AssociationId, ConnState, Event, Notification, NotificationOrData,
    SendOptions, SocketToAssociation,
};
use std::net::SocketAddr;
use std::os::fd::{AsFd, AsRawFd, BorrowedFd, OwnedFd, RawFd};
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicUsize, Ordering};
use std::sync::{Mutex, PoisonError};
use std::task::{Context, Poll, ready};
use tokio::io::Interest;
use tokio::io::unix::{AsyncFd, AsyncFdReadyGuard};

#[cfg(fuzzing)]
pub(crate) mod fuzzing;
mod notifications;
mod receive;
pub(crate) mod sys;
use receive::{DEFAULT_MAX_MESSAGE_SIZE, PartialMessage};

#[derive(Debug)]
pub(crate) struct SocketCore {
    fd: AsyncFd<OwnedFd>,
    style: SocketToAssociation,
    // The message that the socket has in parts, if any: it has one at most.
    partial: Mutex<Option<PartialMessage>>,
    max_message_size: AtomicUsize,
    // How the association of a one-to-one socket ended, once a call has learned of it:
    // `RUNNING`, `SHUT_DOWN`, or the error number of an association that was aborted or lost.
    // Linux reports either end once, to the call that happens to be there, or not at all:
    // `recv` and `send` both record it here, and both repeat it.
    end: AtomicI32,
    // This side has shut the socket down for reading: `recv` then returns the end of the
    // stream while the association lives, and `send` still sends.
    read_shutdown: AtomicBool,
    // The association changes are subscribed for the crate alone and not passed on to the
    // caller, who has not asked for them: `recv` of a one-to-one socket learns of the end of
    // its association through them.
    quiet_changes: AtomicBool,
    // The association came up while its changes were the crate's alone: the notification of
    // that, which comes first, is not passed on to a caller who subscribes to them later.
    quiet_comm_up: AtomicBool,
    // The errors of messages that a batch of reads discarded after others that it delivered,
    // which the next calls return first, one each.
    pending: Mutex<std::collections::VecDeque<std::io::Error>>,
    has_pending: AtomicBool,
    // Held by every send while it calls the kernel: a batch of sends counts on the room
    // that it found in the send buffer, which no send of another task takes meanwhile.
    sending: Mutex<()>,
}

std::thread_local! {
    // The buffers of the batches of reads of the thread, made at its first batch.
    static SLOTS: std::cell::RefCell<Option<sys::Slots>> = const { std::cell::RefCell::new(None) };
    // Whether each message of a batch of sends goes with `MSG_MORE`.
    static FLAGS: std::cell::RefCell<Vec<bool>> = const { std::cell::RefCell::new(Vec::new()) };
    // What the reads of a batch gave, kept for the vector's room.
    static RESULTS: std::cell::Cell<Vec<std::io::Result<Option<NotificationOrData>>>> =
        const { std::cell::Cell::new(Vec::new()) };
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
            "a message has one octet at least: SCTP has no empty message",
        ));
    }
    Ok(())
}

// What one batch of reads gave.
enum Batch {
    // Parts of messages, none whole yet.
    Parts,
    // This many messages and notifications, appended.
    Delivered(usize),
    // The end of the association of a one-to-one socket that was shut down.
    End,
}

fn style_name(style: SocketToAssociation) -> &'static str {
    match style {
        SocketToAssociation::OneToOne => "one-to-one",
        _ => "one-to-many",
    }
}

const RUNNING: i32 = 0;
const SHUT_DOWN: i32 = -1;

impl SocketCore {
    pub(crate) fn new(domain: libc::c_int, style: SocketToAssociation) -> std::io::Result<Self> {
        let fd = sys::sctp_socket_internal(domain, style)?;
        // The stream, payload protocol and association of each message. Accepted and
        // peeled-off sockets inherit the setting.
        sys::request_rcvinfo_internal(fd.as_fd())?;
        let core = Self::register(fd, style)?;
        // Listeners, the associations that they accept and those that connect.
        if style == SocketToAssociation::OneToOne {
            core.hear_of_the_end()?;
        }
        Ok(core)
    }

    // On a one-to-one socket, the association changes, which make the socket readable when
    // the association ends: Linux reports an abort as an error alone otherwise, which wakes
    // `recv` and not a caller of `poll_recv`, who waits for the socket to be readable.
    fn hear_of_the_end(&self) -> std::io::Result<()> {
        if !sys::sctp_event_subscribed_internal(self.as_fd(), Event::Association)? {
            sys::sctp_subscribe_event_internal(self.as_fd(), Event::Association, true)?;
            self.quiet_changes.store(true, Ordering::Release);
        }
        Ok(())
    }

    // Whether `notification` is not for the caller: an association change that the caller
    // has not subscribed to, or the notification that the association came up, which came
    // while it had not.
    fn quiet(&self, notification: &Notification) -> bool {
        let Notification::AssociationChange(change) = notification else {
            return false;
        };
        if change.state == AssocChangeState::CommUp
            && self.quiet_comm_up.swap(false, Ordering::AcqRel)
        {
            return true;
        }
        self.quiet_changes.load(Ordering::Acquire)
    }

    fn register(fd: OwnedFd, style: SocketToAssociation) -> std::io::Result<Self> {
        // Tokio 1.53.3 deprecates `AsyncFd::new` for a value that may close its descriptor
        // while it is registered. An `OwnedFd` keeps it open until the `AsyncFd` drops it,
        // after the registration. `AsyncFd::register`, which says so, is not in the
        // versions of Tokio before it, which the crate takes.
        #[allow(deprecated)]
        let fd = AsyncFd::new(fd)?;
        Ok(Self {
            fd,
            style,
            partial: Mutex::new(None),
            max_message_size: AtomicUsize::new(DEFAULT_MAX_MESSAGE_SIZE),
            end: AtomicI32::new(RUNNING),
            read_shutdown: AtomicBool::new(false),
            quiet_changes: AtomicBool::new(false),
            quiet_comm_up: AtomicBool::new(false),
            pending: Mutex::new(std::collections::VecDeque::new()),
            has_pending: AtomicBool::new(false),
            sending: Mutex::new(()),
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
        core.hear_of_the_end()?;
        Ok(core)
    }

    // That `call` is for a socket of `style`, and what to call on a socket of the other.
    pub(crate) fn require_style(
        &self,
        style: SocketToAssociation,
        call: &str,
    ) -> std::io::Result<()> {
        if self.style == style {
            return Ok(());
        }
        let instead = match style {
            SocketToAssociation::OneToOne => {
                "`Socket::into_endpoint` makes it an endpoint, whose `connect` starts an \
                 association and which receives those of its peers"
            }
            _ => "`Socket::listen` accepts associations on it, and `Socket::connect` starts one",
        };
        Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!(
                "`{call}` is for a {} socket, and this one is {}: {instead}",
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
                .fd
                .ready(Interest::READABLE | Interest::WRITABLE)
                .await?;
            let error = sys::socket_error(self.as_fd())?;
            if error != 0 {
                return Err(std::io::Error::from_raw_os_error(error));
            }
            let status =
                sys::sctp_get_status_internal(self.as_fd(), assoc_id).map_err(|error| {
                    if error.raw_os_error() == Some(libc::EINVAL) {
                        std::io::Error::from_raw_os_error(libc::ECONNREFUSED)
                    } else {
                        error
                    }
                })?;
            if status.state == ConnState::Established {
                self.came_up();
                return Ok(self);
            }
            guard.clear_ready();
        }
    }

    // The async calls wait with `ready`, not with their `poll_` twin in a `poll_fn`: the
    // readiness that a poll waits for keeps one waker, and of two tasks that wait at once one
    // would never wake.
    pub(crate) async fn accept(&self) -> std::io::Result<(Self, SocketAddr)> {
        self.require_style(SocketToAssociation::OneToOne, "accept")?;
        loop {
            let mut guard = self.fd.ready(Interest::READABLE).await?;
            if let Ok(accepted) = guard.try_io(|inner| sys::accept_once(inner.as_fd())) {
                let (fd, address) = accepted?;
                return Ok((self.accepted(fd)?, address));
            }
        }
    }

    pub(crate) fn poll_accept(
        &self,
        cx: &mut Context<'_>,
    ) -> Poll<std::io::Result<(Self, SocketAddr)>> {
        self.require_style(SocketToAssociation::OneToOne, "accept")?;
        let (fd, address) = loop {
            let mut guard = ready!(self.fd.poll_read_ready(cx))?;
            if let Ok(result) = guard.try_io(|inner| sys::accept_once(inner.as_fd())) {
                break result?;
            }
        };
        Poll::Ready(self.accepted(fd).map(|accepted| (accepted, address)))
    }

    fn accepted(&self, fd: OwnedFd) -> std::io::Result<Self> {
        let accepted = Self::from_association(fd)?;
        accepted.set_max_message_size(self.max_message_size());
        // It has the subscriptions of this socket.
        let quiet = self.quiet_changes.load(Ordering::Acquire);
        accepted.quiet_changes.store(quiet, Ordering::Release);
        accepted.came_up();
        Ok(accepted)
    }

    // The association of a one-to-one socket is up.
    fn came_up(&self) {
        let quiet = self.quiet_changes.load(Ordering::Acquire);
        self.quiet_comm_up.store(quiet, Ordering::Release);
    }

    pub(crate) fn peeloff(&self, assoc_id: AssociationId) -> std::io::Result<Self> {
        self.require_style(SocketToAssociation::OneToMany, "peeloff")?;
        let partial = self.partial.lock().unwrap_or_else(PoisonError::into_inner);
        if partial
            .as_ref()
            .is_some_and(|message| message.belongs_to(assoc_id))
        {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "cannot peel off an association during partial record delivery",
            ));
        }
        let peeled = sys::sctp_peeloff_internal(self.as_fd(), assoc_id).map_err(|error| {
            // Linux's answer for an association that the endpoint does not have
            if error.raw_os_error() == Some(libc::EINVAL) {
                std::io::Error::new(
                    std::io::ErrorKind::NotFound,
                    format!("the endpoint has no association {assoc_id} to peel off"),
                )
            } else {
                error
            }
        })?;
        let peeled = Self::from_association(peeled)?;
        peeled.set_max_message_size(self.max_message_size());
        // It has the subscriptions of the endpoint, and those of a one-to-one socket.
        peeled.hear_of_the_end()?;
        Ok(peeled)
    }

    // The next message or notification. `None` is the end of an association that was shut
    // down, which a one-to-one socket alone has.
    pub(crate) async fn recv(&self) -> std::io::Result<Option<NotificationOrData>> {
        if let Some(error) = self.take_pending() {
            return Err(error);
        }
        loop {
            if let Some(end) = self.end() {
                return self.after_the_end(end);
            }
            let mut guard = self.fd.ready(Interest::READABLE | Interest::ERROR).await?;
            // Another task may have seen the end while this one waited.
            if let Some(end) = self.end() {
                return self.after_the_end(end);
            }
            let received = guard.try_io(|inner| self.receive_once(inner.as_fd()));
            if let Ok(result) = received
                && let Some(result) = self.note_received(result)
            {
                return result;
            }
        }
    }

    // `recv` as a poll: it waits for the socket to be readable, which the end of an
    // association of a one-to-one socket makes it, through its association changes.
    pub(crate) fn poll_recv(
        &self,
        cx: &mut Context<'_>,
    ) -> Poll<std::io::Result<Option<NotificationOrData>>> {
        if let Some(error) = self.take_pending() {
            return Poll::Ready(Err(error));
        }
        loop {
            if let Some(end) = self.end() {
                return Poll::Ready(self.after_the_end(end));
            }
            let mut guard = ready!(self.fd.poll_read_ready(cx))?;
            if let Some(end) = self.end() {
                return Poll::Ready(self.after_the_end(end));
            }
            let received = guard.try_io(|inner| self.receive_once(inner.as_fd()));
            if let Ok(result) = received
                && let Some(result) = self.note_received(result)
            {
                return Poll::Ready(result);
            }
        }
    }

    fn receive_once(&self, fd: BorrowedFd<'_>) -> std::io::Result<Option<NotificationOrData>> {
        let mut partial = self.partial.lock().unwrap_or_else(PoisonError::into_inner);
        receive::receive_message(&mut partial, self.max_message_size(), |buffer| {
            sys::sctp_recvmsg_once(fd, buffer)
        })
    }

    // The next error that a batch of reads left for a later call.
    fn take_pending(&self) -> Option<std::io::Error> {
        if !self.has_pending.load(Ordering::Acquire) {
            return None;
        }
        let mut pending = self.pending.lock().unwrap_or_else(PoisonError::into_inner);
        let error = pending.pop_front();
        self.has_pending
            .store(!pending.is_empty(), Ordering::Release);
        error
    }

    fn leave_pending(&self, error: std::io::Error) {
        let mut pending = self.pending.lock().unwrap_or_else(PoisonError::into_inner);
        pending.push_back(error);
        self.has_pending.store(true, Ordering::Release);
    }

    // Up to `limit` messages and notifications, appended to `out`, waiting for the first:
    // those that one batch of reads makes whole. 0 is the end of the association of a
    // one-to-one socket that was shut down, as `None` is for `recv`.
    pub(crate) fn poll_recv_many(
        &self,
        cx: &mut Context<'_>,
        out: &mut Vec<NotificationOrData>,
        limit: usize,
    ) -> Poll<std::io::Result<usize>> {
        if limit == 0 {
            return Poll::Ready(Ok(0));
        }
        if let Some(error) = self.take_pending() {
            return Poll::Ready(Err(error));
        }
        loop {
            if let Some(end) = self.end() {
                return Poll::Ready(self.after_the_end_many(end, out));
            }
            let mut guard = ready!(self.fd.poll_read_ready(cx))?;
            if let Some(result) = self.try_recv_many(&mut guard, out, limit) {
                return Poll::Ready(result);
            }
        }
    }

    pub(crate) async fn recv_many(
        &self,
        out: &mut Vec<NotificationOrData>,
        limit: usize,
    ) -> std::io::Result<usize> {
        if limit == 0 {
            return Ok(0);
        }
        if let Some(error) = self.take_pending() {
            return Err(error);
        }
        loop {
            if let Some(end) = self.end() {
                return self.after_the_end_many(end, out);
            }
            let mut guard = self.fd.ready(Interest::READABLE | Interest::ERROR).await?;
            if let Some(result) = self.try_recv_many(&mut guard, out, limit) {
                return result;
            }
        }
    }

    // One batch of reads once the socket is readable. `None` when there is nothing to return
    // yet, or another task has seen the end.
    fn try_recv_many(
        &self,
        guard: &mut AsyncFdReadyGuard<'_, OwnedFd>,
        out: &mut Vec<NotificationOrData>,
        limit: usize,
    ) -> Option<std::io::Result<usize>> {
        if self.end().is_some() {
            return None;
        }
        match guard.try_io(|inner| self.receive_batch_once(inner.as_fd(), out, limit)) {
            Ok(Ok(Batch::Parts)) | Err(_) => None,
            Ok(Ok(Batch::Delivered(count))) => Some(Ok(count)),
            Ok(Ok(Batch::End)) => Some(Ok(0)),
            Ok(Err(error)) => self
                .note_received(Err(error))
                .map(|result| result.map(|_| 0)),
        }
    }

    // `after_the_end` for a batch, which has one item at most.
    fn after_the_end_many(
        &self,
        end: std::io::Result<()>,
        out: &mut Vec<NotificationOrData>,
    ) -> std::io::Result<usize> {
        let received = self.after_the_end(end)?;
        let count = usize::from(received.is_some());
        out.extend(received);
        Ok(count)
    }

    // One batch of reads, without waiting, its parts assembled. `WouldBlock` when the kernel
    // has nothing, which clears the readiness. An error of a message that comes after others
    // that are delivered is left for the next call.
    fn receive_batch_once(
        &self,
        fd: BorrowedFd<'_>,
        out: &mut Vec<NotificationOrData>,
        limit: usize,
    ) -> std::io::Result<Batch> {
        let mut partial = self.partial.lock().unwrap_or_else(PoisonError::into_inner);
        let mut results = RESULTS.take();
        let read = SLOTS.with_borrow_mut(|slots| {
            let slots = slots.get_or_insert_with(sys::Slots::new);
            match sys::sctp_recvmmsg_once(fd, slots, limit) {
                Ok(_) => {}
                Err(error) if error.kind() == std::io::ErrorKind::Interrupted => return Ok(()),
                Err(error) => return Err(error),
            }
            let slots = &*slots;
            receive::receive_batch(
                &mut partial,
                self.max_message_size(),
                slots
                    .pieces()
                    .iter()
                    .enumerate()
                    .map(|(index, piece)| (slots.octets(index, piece), piece)),
                &mut results,
            );
            Ok(())
        });
        if let Err(error) = read {
            // Mostly `WouldBlock`: the vector stays for the next batch
            RESULTS.set(results);
            return Err(error);
        }
        drop(partial);
        let mut delivered = 0;
        let mut first_error = None;
        let mut end = false;
        for result in results.drain(..) {
            match self.note_received(result) {
                None => {}
                Some(Ok(Some(received))) => {
                    out.push(received);
                    delivered += 1;
                }
                // Nothing comes after the end
                Some(Ok(None)) => end = true,
                Some(Err(error)) if delivered == 0 && first_error.is_none() => {
                    first_error = Some(error);
                }
                Some(Err(error)) => self.leave_pending(error),
            }
        }
        RESULTS.set(results);
        if let Some(error) = first_error {
            if delivered == 0 {
                return Err(error);
            }
            self.leave_pending(error);
        }
        Ok(if delivered > 0 {
            Batch::Delivered(delivered)
        } else if end {
            Batch::End
        } else {
            Batch::Parts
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
        loop {
            if let Some(error) = self.send_end() {
                return Poll::Ready(Err(error));
            }
            let mut guard = ready!(self.fd.poll_write_ready(cx))?;
            if let Some(result) = self.try_send_many(&mut guard, messages) {
                return Poll::Ready(result);
            }
        }
    }

    pub(crate) async fn send_many(&self, messages: &[impl Outgoing]) -> std::io::Result<usize> {
        if messages.is_empty() {
            return Ok(0);
        }
        check_not_empty(messages)?;
        loop {
            if let Some(error) = self.send_end() {
                return Err(error);
            }
            let mut guard = self.fd.writable().await?;
            if let Some(result) = self.try_send_many(&mut guard, messages) {
                return result;
            }
        }
    }

    // One batch of sends once the socket is writable. `None` when it takes nothing yet.
    fn try_send_many(
        &self,
        guard: &mut AsyncFdReadyGuard<'_, OwnedFd>,
        messages: &[impl Outgoing],
    ) -> Option<std::io::Result<usize>> {
        let sent = guard
            .try_io(|inner| self.send_batch_once(inner.as_fd(), messages))
            .ok()?;
        let (assoc_id, first, options) = messages[0].parts();
        Some(sent.map_err(|error| self.send_error(error, assoc_id, first.len(), options)))
    }

    // What a send returns once the association has ended, at each call: the error of one that
    // was aborted or lost, and a broken pipe for one that was shut down.
    fn send_end(&self) -> Option<std::io::Error> {
        let end = self.end()?;
        Some(
            end.err()
                .unwrap_or_else(|| std::io::Error::from_raw_os_error(libc::EPIPE)),
        )
    }

    // The error of a send of `octets` octets. This call may be the one that Linux tells of the
    // end.
    fn send_error(
        &self,
        error: std::io::Error,
        assoc_id: AssociationId,
        octets: usize,
        options: SendOptions,
    ) -> std::io::Error {
        self.note_error(&error);
        if let Some(end) = self.send_end() {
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
    // and the next goes to a stream that the association has. The last message that a batch sends then has no flag, and nothing
    // that it took is held back after it, unless the system runs out of memory for SCTP in
    // the middle of it.
    fn send_batch_once(
        &self,
        fd: BorrowedFd<'_>,
        messages: &[impl Outgoing],
    ) -> std::io::Result<usize> {
        let _sending = self.sending.lock().unwrap_or_else(PoisonError::into_inner);
        FLAGS.with_borrow_mut(|flags| Self::send_flagged(fd, messages, flags))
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

    // How the association of a one-to-one socket has ended, once a call has learned of it:
    // `Ok` for one that was shut down, and the error of one that was aborted or lost.
    fn end(&self) -> Option<std::io::Result<()>> {
        match self.end.load(Ordering::Acquire) {
            RUNNING => None,
            SHUT_DOWN => Some(Ok(())),
            error => Some(Err(std::io::Error::from_raw_os_error(error))),
        }
    }

    // What `recv` returns once the end is known: what the kernel still holds of the
    // association, which a `send` may have learned the end of before it was read, and then
    // the end itself, at each call. Nothing more arrives, so this does not wait.
    fn after_the_end(
        &self,
        end: std::io::Result<()>,
    ) -> std::io::Result<Option<NotificationOrData>> {
        loop {
            match self.receive_once(self.as_fd()) {
                Ok(Some(NotificationOrData::Notification(notification)))
                    if self.quiet(&notification) => {}
                Ok(Some(received)) => return Ok(Some(received)),
                Err(error) if error.kind() == std::io::ErrorKind::InvalidData => {
                    // A message longer than the limit was discarded: the caller is told
                    return Err(error);
                }
                Ok(None) | Err(_) => return end.map(|()| None),
            }
        }
    }

    // Remembers the end of the association of a one-to-one socket when `received` is a sign
    // of it. `None` for a notification that the caller has not subscribed to.
    fn note_received(
        &self,
        received: std::io::Result<Option<NotificationOrData>>,
    ) -> Option<std::io::Result<Option<NotificationOrData>>> {
        if self.style != SocketToAssociation::OneToOne {
            if let Ok(Some(NotificationOrData::Notification(notification))) = &received
                && self.quiet(notification)
            {
                return None;
            }
            return Some(received);
        }
        match &received {
            Ok(Some(NotificationOrData::Notification(
                notification @ Notification::AssociationChange(change),
            ))) => {
                let quiet = self.quiet(notification);
                match change.state {
                    AssocChangeState::ShutdownComplete => self.set_end(SHUT_DOWN),
                    // The error of the socket says whether the peer aborted or was lost. A
                    // `send` that has taken it has recorded the end already.
                    AssocChangeState::CommLost => self.set_end(
                        sys::socket_error(self.as_fd())
                            .ok()
                            .filter(|error| *error != 0)
                            .unwrap_or(libc::ECONNRESET),
                    ),
                    _ => {}
                }
                if quiet {
                    return None;
                }
            }
            // The end of the stream: the peer shut the association down, unless this side
            // has only stopped reading
            Ok(None) => {
                if !self.read_shutdown.load(Ordering::Acquire) {
                    self.set_end(SHUT_DOWN);
                }
                // Another call may have recorded the end first, and shut the socket down
                // for reading to wake this one: the end that was recorded is the answer
                if let Some(end) = self.end() {
                    return Some(end.map(|()| None));
                }
            }
            Err(error) => {
                self.note_error(error);
                if error.raw_os_error().is_some()
                    && let Some(end) = self.end()
                {
                    return Some(end.map(|()| None));
                }
            }
            Ok(Some(NotificationOrData::Notification(notification)))
                if self.quiet(notification) =>
            {
                return None;
            }
            Ok(Some(_)) => {}
        }
        Some(received)
    }

    // Remembers the end of the association of a one-to-one socket when a call failed with
    // `error` and the association is gone: that error is the last thing Linux says of it, to
    // this call alone. Another error leaves the association as it was.
    fn note_error(&self, error: &std::io::Error) {
        if self.style != SocketToAssociation::OneToOne {
            return;
        }
        let gone = sys::sctp_get_status_internal(self.as_fd(), 0)
            .is_err_and(|status| status.raw_os_error() == Some(libc::EINVAL));
        if let (Some(number), true) = (error.raw_os_error(), gone) {
            // What a send gets of an association that was shut down, or that is shutting
            // down: one that was aborted or lost gives its own error first
            self.set_end(match number {
                libc::EPIPE | libc::ESHUTDOWN => SHUT_DOWN,
                number => number,
            });
        }
    }

    fn set_end(&self, end: i32) {
        if self
            .end
            .compare_exchange(RUNNING, end, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
        {
            // Nothing more arrives, so nothing would wake the other tasks that wait in
            // `recv`. Shutting the read side down does: the socket is then readable for
            // good. It fails with `ENOTCONN` on a socket without an association, after it
            // has done that.
            let _ = sys::shutdown_internal(self.as_fd(), std::net::Shutdown::Read);
        }
    }

    // Linux says that a shutdown for writing is complete in an association change alone,
    // which a one-to-one socket has subscribed from its beginning.
    pub(crate) fn shutdown(&self, how: std::net::Shutdown) -> std::io::Result<()> {
        if how != std::net::Shutdown::Write {
            self.read_shutdown.store(true, Ordering::Release);
        }
        sys::shutdown_internal(self.as_fd(), how)
    }

    pub(crate) fn subscribe_events(&self, events: &[Event], on: bool) -> std::io::Result<()> {
        let changes = events.contains(&Event::Association);
        if on {
            sys::sctp_subscribe_events_internal(self.as_fd(), events, on)?;
            if changes {
                self.quiet_changes.store(false, Ordering::Release);
            }
            return Ok(());
        }
        // A one-to-one socket keeps its association changes, which are no longer passed on.
        if !changes || self.style != SocketToAssociation::OneToOne {
            return sys::sctp_subscribe_events_internal(self.as_fd(), events, on);
        }
        self.quiet_changes.store(true, Ordering::Release);
        let others: Vec<Event> = events
            .iter()
            .copied()
            .filter(|event| *event != Event::Association)
            .collect();
        sys::sctp_subscribe_events_internal(self.as_fd(), &others, on)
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
        loop {
            if let Some(error) = self.send_end() {
                return Err(error);
            }
            let mut guard = self.fd.writable().await?;
            if let Some(result) = self.try_send(&mut guard, to, assoc_id, payload, options) {
                return result;
            }
        }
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
        loop {
            if let Some(error) = self.send_end() {
                return Poll::Ready(Err(error));
            }
            let mut guard = ready!(self.fd.poll_write_ready(cx))?;
            if let Some(result) = self.try_send(&mut guard, to, assoc_id, payload, options) {
                return Poll::Ready(result);
            }
        }
    }

    // One send once the socket is writable. `None` when it takes nothing yet.
    fn try_send(
        &self,
        guard: &mut AsyncFdReadyGuard<'_, OwnedFd>,
        to: Option<SocketAddr>,
        assoc_id: AssociationId,
        payload: &[u8],
        options: SendOptions,
    ) -> Option<std::io::Result<()>> {
        let info = SndInfoWire::new(options, assoc_id);
        let sent = guard
            .try_io(|inner| {
                let _sending = self.sending.lock().unwrap_or_else(PoisonError::into_inner);
                sys::sctp_sendmsg_once(inner.as_fd(), to, payload, info)
            })
            .ok()?;
        Some(sent.map_err(|error| self.send_error(error, assoc_id, payload.len(), options)))
    }
}

impl SocketCore {
    // The `EMSGSIZE` of a message longer than the send buffer, said in words.
    fn too_long(&self, octets: usize) -> std::io::Error {
        let buffer = crate::SocketOptions { core: self }
            .send_buffer_size()
            .map(|size| format!(" of {size} octets"))
            .unwrap_or_default();
        std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!(
                "a message of {octets} octets does not fit in the send buffer{buffer} \
                 (SO_SNDBUF): `options().set_send_buffer_size` makes it larger, up to \
                 `net.core.wmem_max`"
            ),
        )
    }

    // The `EINVAL` of a send on a stream that the association does not have, said in words.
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
                    "stream {stream} is not one of the {} outbound streams of the association",
                    status.outstreams
                ),
            )
        })
    }
}

impl AsFd for SocketCore {
    fn as_fd(&self) -> BorrowedFd<'_> {
        self.fd.as_fd()
    }
}

impl AsRawFd for SocketCore {
    fn as_raw_fd(&self) -> RawFd {
        self.fd.as_raw_fd()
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
            *core.partial.lock().unwrap() = partial;
            let error = core.peeloff(7).unwrap_err();
            assert_eq!(error.kind(), std::io::ErrorKind::InvalidInput);
            assert_eq!(error.raw_os_error(), None, "peeloff reached the kernel");
            assert!(core.partial.lock().unwrap().is_some());
            if !notification {
                // The kernel's `EINVAL`, said in words: the endpoint has no association 8
                let error = core.peeloff(8).unwrap_err();
                assert_eq!(error.kind(), std::io::ErrorKind::NotFound);
                assert!(core.partial.lock().unwrap().is_some());
            }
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

    /// A message of a batch goes with `MSG_MORE` when the next is to a stream that the
    /// association has, and not when the next is to one that it lacks, which the kernel
    /// refuses: nothing that it took is held back for that one. A batch that sent nothing
    /// and tried again would loop for good: the test has a thread of its own.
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
                let mut guard = accepted.fd.readable().await.unwrap();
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
