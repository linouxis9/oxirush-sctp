# Changelog

## 0.2.1 - unreleased

Version 0.2.0 can lose messages in these calls. This is fixed:

| Call | What 0.2.0 can lose |
|------|---------------------|
| `ConnectedSocket::close` | The last messages that you sent, if the peer shut down first |
| `recv_many`, `Reader::recv` of a driver | The last messages from the peer, if it then aborts |
| `Socket::connect` | What the peer sent, if it ends the association at once |

A driver can still lose queued messages, if its association ends or if you drop
it. End it with the new `Writer::close`, which fails if a message was lost.

### Added

- `close` of a driver's `Writer` ends the association once every message has arrived at the peer.
- `shutdown` of an endpoint's `Writer` ends one association, after the messages that you queued for it.
- `socket` of a driver's `Writer` gives access to the socket.

### Fixed

Calls that waited for ever, or for too long:

- `send` returns `BrokenPipe` at once after `shutdown`, and while the association shuts down. With a
  full send buffer it waited for the peer. It could also return the error 108 (`ESHUTDOWN`).
- `send` on an endpoint returns `BrokenPipe` when its association ends. With a full send buffer it
  waited for ever, and so did the sends to other peers.
- `send` on an endpoint goes on when its peer reads, with `net.sctp.sndbuf_policy=1` too. It waited for
  ever if another peer did not read.
- `send_many` with more than 1,024 messages holds none back. Linux kept the last ones for seconds.
- `send` fails if the association ended before `accept` returned its socket.
- `recv` returns `None` on a socket that `ConnectedSocket::try_from` made after this side had shut the
  association down.
- `shutdown` and `close` work on a socket that `peeloff` returned.
- Several tasks can wait in `send`, `send_many`, `recv_many` or `accept` on one socket.
- A loop of `recv` lets the other tasks of its thread run while messages arrive.

Wrong results:

- After an abort, or the loss of the peer, every task gets its error. Some could get `None` or
  `BrokenPipe`.
- `connect` succeeds if the peer ends the association at once. It failed.
- `close` fails with `ConnectionReset` if the peer starts again while it waits. It returned `Ok`, and
  the last messages were lost.
- `close` skips an unread message that is too long. It failed with `InvalidData`.
- `peeloff` leaves the association as it is if the process has too many open files. The association
  ended.
- `send` of a driver's `Writer` fails once the `Reader` has returned the end of the association. It
  returned `Ok` for messages that were then dropped. It fails after the end of the driver's runtime too.
- A driver sends a message again if Linux has no memory for it. It ended the association and dropped the
  messages in its queue.
- `driver::spawn` panics on a runtime without timers. The driver accepted messages and sent none.
- A driver compares `DriverConfig::ceiling` with the exact time that a message waited. It rounded the
  time up first.
- An accepted or peeled-off socket has the DSCP of its parent before Linux 6.19 too.
- `AssociationStats::max_rto` and `PeerAddress::srtt` are in milliseconds with every kernel. They were
  in ticks of the kernel's clock, which are 4 ms with `CONFIG_HZ=250`.

### Changed

- The crate needs Tokio 1.36 and Linux 5.1. With Linux 5.0, an endpoint that subscribes to events gets
  those of later associations only.
- `close` can take longer than before: it waits for the peer, up to its timeout.
- An endpoint uses two file descriptors. A socket from `peeloff` uses two once a `send` had to wait for
  room.
- Once a `send` had to wait for room, an endpoint receives notifications for itself. Call `recv`, even if
  the peers send nothing.
- The texts of the errors have one form: what was expected, then what was found. Their kinds do not
  change.

## 0.2.0 - 2026-11-08

### Added

- `OneToManyEndpoint::shutdown(assoc_id)` shuts one association down, beside
  `abort`.
- `ConnectedSocket::try_from(OwnedFd)` imports a descriptor, and turns its
  receive information on.

### Changed

- `SendOptions` alone says how a message is sent. A `OneToManyEndpoint`
  names the association where its calls take one: `send(assoc_id, payload,
  options)`, `poll_send(cx, assoc_id, payload, options)` and
  `send_many(&[(assoc_id, payload, options)])`.
- `ReceivedData` has `stream`, `ppid`, `assoc_id` and `unordered` as fields.
  Every socket receives the stream, the payload protocol identifier and the
  association of each message.
- `subscribe_events(&[Event])` and `unsubscribe_events(&[Event])` apply to
  every association of the socket, also to later ones. Their error names the
  event that the kernel refused.
- `Event` has the events whose notifications the crate parses; the send
  failure is `Event::SendFailure`.
- `SendFailure` has the `stream`, `ppid` and `context` of the message.
- `Socket::connect` and `connectx` return the `ConnectedSocket`;
  `status().assoc_id` has the ID of its association.
- `NotificationOrData` is no longer `#[non_exhaustive]`.
- The writer of a driver has the type of its socket: `driver::Writer<S>`.
  That of an endpoint names the association of each message, as the
  endpoint does.
- An endpoint receives one long message at a time. The messages of the other
  associations wait. `max_message_size` is the limit of its memory.
- The crate logs nothing: it reports through its errors and notifications,
  and no longer depends on `tracing`.

### Removed

- `SendInfo`, `SendData`, `send_data`, `SendOptions::association` and
  `SocketOptions::set_default_sendinfo`.
- `RcvInfo`, `NxtInfo`, `ReceivedData::rcv_info`, `nxt_info`, `stream_id()`,
  `ppid()` and `assoc_id()`, `SocketOptions::request_rcvinfo` and
  `request_nxtinfo`.
- `SubscribeEventAssocId`, `EventSubscriptionError`, and the events
  `DataIo`, `SendFailure` (the deprecated one), `AdaptationLayer`,
  `Authentication`, `StreamReset`, `AssociationReset` and `StreamChange`.
- `recv_into`, `poll_recv_into` and `ReceivedInto`.
- `poll_send_many` and `poll_recv_many` of both socket types; the methods
  of `driver::Batched`, which is a sealed marker.
- `SocketOptions::set_max_assembly` and `max_assembly`.
- `ConnectedSocket::from_rawfd`.

### Migration from 0.1

| 0.1 | 0.2 |
|-----|-----|
| `socket.send_data(SendData::new(payload))` | `socket.send(&payload, SendOptions::new())` |
| `SendData::new(payload).with_info(SendInfo::from(options))` | `send(&payload, options)` |
| `SendInfo { flags: SendInfo::UNORDERED, .. }` | `SendOptions::new().unordered(true)` |
| `SendInfo { flags: SendInfo::EOF, assoc_id, .. }` on an endpoint | `endpoint.shutdown(assoc_id)` |
| `SendInfo { flags: SendInfo::ABORT, .. }` | `abort(reason)`, `endpoint.abort(assoc_id, reason)` |
| `options().set_default_sendinfo(info)` | the options of each send |
| `endpoint.send(payload, SendOptions::new().association(id))` | `endpoint.send(id, payload, SendOptions::new())` |
| `endpoint.send_many(&[(payload, options.association(id))])` | `endpoint.send_many(&[(id, payload, options)])` |
| `failure.snd_info.sid`, `.ppid`, `.context` | `failure.stream`, `.ppid`, `.context` |
| `message.stream_id()`, `message.ppid()`, `message.assoc_id()` | `message.stream`, `message.ppid`, `message.assoc_id` |
| `message.rcv_info.unwrap().flags & 1 != 0` | `message.unordered` |
| `options().request_rcvinfo(true)` | nothing: always on |
| `options().request_nxtinfo(true)`, `message.nxt_info` | none |
| `subscribe_events(&events, SubscribeEventAssocId::All)` | `subscribe_events(&events)` |
| `Event::SendFailureEvent` | `Event::SendFailure` |
| `let (socket, assoc_id) = socket.connect(address).await?` | `let socket = socket.connect(address).await?; let assoc_id = socket.status()?.assoc_id;` |
| `unsafe { ConnectedSocket::from_rawfd(fd) }` | `ConnectedSocket::try_from(OwnedFd::from(..))` |
| `socket.recv_into(&mut buffer)` | `socket.recv()` |
| `poll_send_many`, `poll_recv_many` | `send_many`, `recv_many` |
| `driver::Writer` | `driver::Writer<ConnectedSocket>`, `driver::Writer<OneToManyEndpoint>` |
| `endpoint_writer.send(payload, options.association(id))` | `endpoint_writer.send(id, payload, options)` |
| `options().set_max_assembly(octets)` | `options().set_max_message_size(octets)` bounds the one message in parts |
| `match received { Data(..) => .., Notification(..) => .., _ => .. }` | without the `_` arm |
| a `tracing` filter for `oxirush_sctp` | the errors and notifications |

## 0.1.1 - 2026-10-31

### Added

- `SocketOptions::association_stats` returns the statistics of one association
  (`SCTP_GET_ASSOC_STATS`), as `AssociationStats`.

## 0.1.0 - 2026-10-24

First release, started as a fork of sctp-rs 0.3.1 whose API it does not keep.

- Async SCTP sockets for Tokio on Linux: `Socket`, `Listener`,
  `ConnectedSocket` and `OneToManyEndpoint`.
- `SocketOptions`, multihoming (`bindx`, `connectx`) and notifications.
- `close(deadline)`, which closes without loss.
- `send_many`, `recv_many` and the module `driver`, which work in batches.
- Linux 5.0 or later, Rust 1.88 or later.
