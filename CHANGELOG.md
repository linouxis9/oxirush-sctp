# Changelog

## Unreleased

Version 0.2.0 can lose messages. Update if you use one of these calls:

| Call | What 0.2.0 can lose |
|------|------------------|
| `ConnectedSocket::close` | The last messages that you sent, if the peer shut down first |
| `recv_many`, `Reader::recv` of a driver | The last messages from the peer, if it then aborts |
| `Socket::connect` | What the peer sent, if it ends the association at once |
| `Writer::send` of a driver | A message for which it returned `Ok`, if the association ends meanwhile |
| Dropping a `Writer` and its `Reader` | The last messages that you sent, if you have not read everything |

With 0.2.0, `send`, `send_many`, `recv`, `recv_many` and `accept` can also wait for ever.

### Added

- `close` of a driver's `Writer` ends the association once the peer has received everything. It fails
  if a message was lost. With 0.2.0, let the peer end the association: read until the `Reader` returns
  `None`, then drop it.
- `shutdown` of an endpoint's `Writer` ends one association, after the messages that you queued for it.

### Fixed

Messages that were lost:

- `close` returns when the peer has received everything. If the peer had shut down first, `close`
  returned `Ok` at once, and the peer could miss the last messages. With 0.2.0, call
  `shutdown(Write)` instead, and drop the socket once `status` fails.
- `recv_many` and the `Reader` of a driver return the messages that came before an abort, then its
  error. They returned the error first. With 0.2.0, call `recv_many` again after an error, until it
  returns the error a second time. The `Reader` loses the messages.
- `connect` succeeds if the peer ends the association at once, and `recv` returns what the peer sent.
  `connect` failed with `ConnectionRefused` or `ConnectionReset`.
- `send` of a driver's `Writer` returns `Closed` if the writer stops meanwhile. It could return `Ok`
  for a message that was neither sent nor counted in `Overload::failed`.

Calls that waited for ever, or for too long:

- `send` returns `BrokenPipe` at once after `shutdown(Write)` or `shutdown(Both)`. With a full send
  buffer it waited for the peer to read, and `shutdown(Both)` made it use CPU time. With 0.2.0, do
  not call `shutdown` while a `send` waits, nor `send` after `shutdown`.
- `send` returns `BrokenPipe` at once while the association shuts down. With a full send buffer it
  waited for the peer.
- `send` on an endpoint returns `BrokenPipe` when its association ends. If the send buffer was full,
  it waited for ever, and so did the sends to other peers. With 0.2.0, send from one task and
  subscribe to `Event::Association`, which avoids most of these cases.
- `send` fails if the association ended before `accept` returned its socket. It waited for ever.
- `recv` returns `None` on a socket that `ConnectedSocket::try_from` made after this side had shut the
  association down. It could wait for ever.
- `shutdown` and `close` work on a socket that `peeloff` returned. The peer learned nothing of a
  `shutdown`, and `close` always failed with `TimedOut`.
- Several tasks can wait in `send`, `send_many`, `recv_many` or `accept` on one socket. One of them
  could wait for ever. With 0.2.0, use one task for each kind of call.
- A loop of `recv` lets the other tasks of its thread run while messages arrive.

Wrong results:

- After an abort, or the loss of the peer, every task gets its error. With several tasks on one
  socket, some could get `None` or `BrokenPipe`, as after a shutdown.
- `send` returns `BrokenPipe` while the association shuts down. It could return the error 108
  (`ESHUTDOWN`), and `recv` then returned that error, not `None`.
- `close` skips an unread message that is too long. It failed with `InvalidData`.
- A driver compares `DriverConfig::ceiling` with the time that each message waited. It rounded the
  time up to a power of two first, so 66 ms counted as more than 100 ms.

### Changed

- The crate needs Tokio 1.36.
- `close` can take longer than before: it waits for the peer, up to its deadline.
- An endpoint, or a socket from `peeloff`, uses a second file descriptor once a `send` had to wait
  for room.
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
