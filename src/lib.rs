//! Async SCTP sockets for [Tokio](https://tokio.rs) on Linux.
//!
//! SCTP carries whole messages over an *association*, its word for a connection. An association has
//! several *streams*. Messages of one stream arrive in order, and a stream does not wait for the
//! others. Each message has a *payload protocol identifier* (PPID), a number that says what it
//! contains. For example, 60 is NGAP.
//!
//! The protocol runs in the Linux kernel. Many systems load it by themselves. If
//! [`Socket::new_v4`] fails with "Protocol not supported", run `sudo modprobe sctp`.
//!
//! # Examples
//!
//! ```rust
//! use oxirush_sctp::{NotificationOrData, SendOptions, Socket, SocketToAssociation};
//!
//! #[tokio::main(flavor = "current_thread")]
//! async fn main() -> Result<(), Box<dyn std::error::Error>> {
//!     // Stream 1, and the payload protocol identifier 60, which is NGAP
//!     let options = SendOptions::new().stream(1).ppid(60);
//!
//!     let socket = Socket::new_v4(SocketToAssociation::OneToOne)?;
//!     socket.bind("127.0.0.1:0".parse()?)?;
//!     let listener = socket.listen(5)?;
//!     let address = listener.local_addr()?;
//!
//!     let server = async {
//!         let (association, _peer) = listener.accept().await?;
//!         if let Some(NotificationOrData::Data(message)) = association.recv().await? {
//!             assert_eq!(&message.payload[..], b"ping");
//!             assert_eq!((message.stream, message.ppid), (1, 60));
//!             association.send(b"pong", options).await?;
//!         }
//!         std::io::Result::Ok(())
//!     };
//!     let client = async {
//!         let socket = Socket::new_v4(SocketToAssociation::OneToOne)?;
//!         let association = socket.connect(address).await?;
//!         association.send(b"ping", options).await?;
//!         if let Some(NotificationOrData::Data(message)) = association.recv().await? {
//!             assert_eq!(&message.payload[..], b"pong");
//!         }
//!         std::io::Result::Ok(())
//!     };
//!     let (server, client) = tokio::join!(server, client);
//!     Ok(server.and(client)?)
//! }
//! ```
//!
//! The [README](https://github.com/linouxis9/oxirush-sctp#readme) has more examples.
//!
//! # Which type to use
//!
//! Create a [`Socket`], set its [`options`][Socket::options], and turn it into one of these:
//!
//! | You want | Use |
//! |----------|-----|
//! | A client | [`Socket::connect`], which returns a [`ConnectedSocket`] |
//! | A server with one socket for each association | [`Socket::listen`], which returns a [`Listener`] |
//! | All associations on one socket | [`Socket::into_endpoint`], which returns a [`OneToManyEndpoint`] |
//!
//! If several tasks send many small messages, give the socket to a [`driver`]. It sends them in
//! batches.
//!
//! # Good to know
//!
//! - Small messages can wait 200 ms. Call [`set_nodelay(true)`][SocketOptions::set_nodelay] to send
//!   them at once.
//! - A client that is not bound offers every address of the host to its peer. Call [`Socket::bind`]
//!   first to offer one address only.
//! - A message must fit in the send buffer.
//!   [`set_send_buffer_size`][SocketOptions::set_send_buffer_size] changes its size.
//! - The default receive buffer is about 200 KB. When it is full, the sender can stop for several
//!   seconds, and a message longer than the buffer may never arrive. Call
//!   [`set_recv_buffer_size`][SocketOptions::set_recv_buffer_size] on the receiver.
//! - A received message longer than 4 MiB is discarded, and `recv` returns an `InvalidData` error.
//!   [`set_max_message_size`][SocketOptions::set_max_message_size] changes the limit.
//! - If you drop a socket before you have read everything, messages that you sent can be lost.
//!   [`ConnectedSocket::close`] closes without loss.
//! - A peer that disappears is noticed late. By default, `connect` fails after about 6 minutes: put it
//!   in a `tokio::time::timeout`. An association ends 3 to 10 minutes after the last answer. To notice
//!   it earlier, use [`set_association_params`][SocketOptions::set_association_params],
//!   [`set_rto_info`][SocketOptions::set_rto_info] and
//!   [`set_peer_address_params`][SocketOptions::set_peer_address_params], which sets the heartbeat.
//!
//! # The end of an association
//!
//! On a [`ConnectedSocket`], `recv` first returns the messages that had arrived. Then every call
//! returns the same result:
//!
//! | What happened | `recv` | `send` |
//! |---------------|--------|--------|
//! | The peer closed or shut down | `None` | `BrokenPipe` |
//! | The peer aborted, or closed before it had read everything | `ConnectionReset` | `ConnectionReset` |
//! | Linux aborted, because the peer broke the protocol | `ConnectionAborted` | `ConnectionAborted` |
//! | The peer no longer answers | `TimedOut` | `TimedOut` |
//! | You called `shutdown(Shutdown::Write)` | the last messages of the peer, then `None` | `BrokenPipe` |
//! | You called `shutdown(Shutdown::Read)` | `None` | still works |
//! | You called `shutdown(Shutdown::Both)` | `None` | `BrokenPipe` |
//!
//! `Shutdown` is `std::net::Shutdown` here. An `InvalidData` error of `recv` is not an end: a message
//! was too long, and the next call returns the next one.
//!
//! If the program or the host of the peer starts again and connects from the same port, the association
//! goes on. The messages that the peer had not received are lost, and `send` returns no error.
//! Subscribe to [`Event::Association`] to learn of it.
//!
//! After the end, `status`, `peer_addrs` and `paths` fail with `InvalidInput`. Keep the address that
//! `accept` returned if you need it later.
//!
//! This loop reads until the peer closes:
//!
//! ```no_run
//! # async fn serve(association: oxirush_sctp::ConnectedSocket) -> std::io::Result<()> {
//! while let Some(received) = association.recv().await? {
//!     println!("{received:?}");
//! }
//! # Ok(())
//! # }
//! ```
//!
//! A [`OneToManyEndpoint`] has no such end. Subscribe to [`Event::Association`] to learn when one
//! of its associations ends.
//!
//! # The C API
//!
//! This table is for readers who know the sockets API of SCTP ([RFC
//! 6458](https://www.rfc-editor.org/rfc/rfc6458.html)).
//!
//! | C | This crate |
//! |---|------------|
//! | `sctp_bindx`, `sctp_connectx`, `sctp_peeloff` | [`Socket::bindx`], [`Socket::connectx`], [`OneToManyEndpoint::peeloff`] |
//! | `sctp_getpaddrs`, `sctp_getladdrs` | `peer_addrs`, `local_addrs` |
//! | `SCTP_SNDINFO`, `SCTP_RCVINFO` | [`SendOptions`], [`ReceivedData`] |
//! | `SCTP_EVENT` | [`subscribe_events`][SocketOptions::subscribe_events], [`Event`], [`Notification`] |
//! | `SCTP_INITMSG` | [`set_init_params`][SocketOptions::set_init_params] |
//! | `SCTP_NODELAY` | [`set_nodelay`][SocketOptions::set_nodelay] |
//! | `SCTP_RTOINFO` | [`set_rto_info`][SocketOptions::set_rto_info] |
//! | `SCTP_ASSOCINFO` | [`set_association_params`][SocketOptions::set_association_params] |
//! | `SCTP_DELAYED_SACK` | [`set_sack_info`][SocketOptions::set_sack_info] |
//! | `SCTP_PRIMARY_ADDR` | [`set_primary_address`][SocketOptions::set_primary_address] |
//! | `SCTP_PEER_ADDR_PARAMS` | [`set_peer_address_params`][SocketOptions::set_peer_address_params], [`request_heartbeat`][SocketOptions::request_heartbeat] |
//! | `SCTP_GET_PEER_ADDR_INFO` | `paths`, [`peer_address_info`][SocketOptions::peer_address_info] |
//! | `SCTP_STATUS` | `status` |
//! | `SCTP_GET_ASSOC_STATS` | [`association_stats`][SocketOptions::association_stats] |
//! | `SO_LINGER`, `SO_REUSEADDR` | [`set_linger`][SocketOptions::set_linger], [`set_reuseaddr`][SocketOptions::set_reuseaddr] |
//! | `SO_SNDBUF`, `SO_RCVBUF` | [`set_send_buffer_size`][SocketOptions::set_send_buffer_size], [`set_recv_buffer_size`][SocketOptions::set_recv_buffer_size] |
//! | `IP_TOS`, `IPV6_TCLASS` | [`set_dscp`][SocketOptions::set_dscp] |
//!
//! For any other option, use the descriptor of the socket: every type implements `AsFd`.
//!
//! # The OxiRush family
//! - [oxirush-utils](https://docs.rs/oxirush-utils): 3GPP identities and JSON trees.
//! - [oxirush-aper](https://docs.rs/oxirush-aper): the aligned PER codec of NGAP and S1AP.
//! - [oxirush-nas](https://docs.rs/oxirush-nas): the NAS messages of 5G and 4G.
//! - [oxirush-security](https://docs.rs/oxirush-security): NAS security, AKA and key derivation.
//! - [oxirush-ngap](https://docs.rs/oxirush-ngap): NGAP, between a gNB and an AMF.
//! - [oxirush-s1ap](https://docs.rs/oxirush-s1ap): S1AP, between an eNB and an MME.
//! - [oxirush-gtp-u](https://docs.rs/oxirush-gtp-u): GTP-U tunnels and a test UPF.
//! - [oxirush-pfcp](https://docs.rs/oxirush-pfcp): PFCP, between an SMF and a UPF.
#![warn(missing_docs)]

#[cfg(not(any(target_os = "linux", target_os = "android")))]
compile_error!(
    "oxirush-sctp is for Linux: it calls the SCTP of the Linux kernel through its sockets API"
);

mod connected_socket;
pub mod driver;
mod endpoint;
mod listener;
mod options;
mod socket;

#[doc(inline)]
pub use socket::Socket;

#[doc(inline)]
pub use listener::Listener;

#[doc(inline)]
pub use connected_socket::ConnectedSocket;

#[doc(inline)]
pub use endpoint::OneToManyEndpoint;

#[doc(inline)]
pub use options::SocketOptions;

mod internal;

// What `cargo fuzz` drives, which builds the crate with `--cfg fuzzing`: the readers of what
// the kernel hands over. No other build has this module.
#[cfg(fuzzing)]
#[doc(hidden)]
pub mod fuzzing {
    pub use crate::internal::fuzzing::*;
}

mod consts;

mod types;

#[doc(inline)]
pub use types::{
    AssocChangeState, AssociationChange, AssociationId, AssociationParams, AssociationStats,
    BindxFlags, ConnState, ConnStatus, Event, InitParams, Notification, NotificationOrData,
    PartialDelivery, PathState, PeerAddress, PeerAddressChange, PeerAddressParams,
    PeerAddressState, ReceivedData, RemoteError, RtoInfo, SackInfo, SendFailure, SendOptions,
    Shutdown, SocketToAssociation,
};

/// The examples of the README, as documentation tests.
#[cfg(doctest)]
#[doc = include_str!("../README.md")]
struct _Readme;

/// Runs a unit test in its own thread, and ends the whole run if it takes more than 5 s. A
/// thread that loops for ever cannot be stopped.
#[cfg(test)]
fn bounded<F: Future<Output = ()>>(test: impl FnOnce() -> F + Send + 'static) {
    use std::io::Write;
    let name = std::thread::current().name().unwrap_or("a test").to_owned();
    let (done, finished) = std::sync::mpsc::channel();
    let thread = std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(test());
        let _ = done.send(());
    });
    let bound = std::time::Duration::from_secs(5);
    if let Err(std::sync::mpsc::RecvTimeoutError::Timeout) = finished.recv_timeout(bound) {
        let _ = writeln!(std::io::stderr(), "{name} still runs after {bound:?}");
        std::process::exit(101);
    }
    if let Err(panic) = thread.join() {
        std::panic::resume_unwind(panic);
    }
}
