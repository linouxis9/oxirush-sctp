# oxirush-sctp

[![Crates.io](https://img.shields.io/crates/v/oxirush-sctp.svg)](https://crates.io/crates/oxirush-sctp)
[![Documentation](https://docs.rs/oxirush-sctp/badge.svg)](https://docs.rs/oxirush-sctp)
[![License](https://img.shields.io/badge/license-Apache--2.0%20OR%20MIT-blue.svg)](COPYRIGHT)

Async SCTP sockets for [Tokio](https://tokio.rs) on Linux.

- Sockets with one association or with many.
- Whole messages, with their stream and their payload protocol identifier.
- Several addresses for each side (multihoming), and notifications.
- Background tasks that send and receive in batches.

SCTP carries whole messages over an *association*, its word for a connection.
An association has several *streams*. Messages of one stream arrive in order,
and a stream does not wait for the others. Each message has a *payload
protocol identifier* (PPID), a number that says what it contains.

```rust
use oxirush_sctp::{NotificationOrData, SendOptions, Socket, SocketToAssociation};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Stream 1. 60 is the payload protocol identifier of NGAP
    let options = SendOptions::new().stream(1).ppid(60);

    let socket = Socket::new_v4(SocketToAssociation::OneToOne)?;
    socket.bind("127.0.0.1:0".parse()?)?;
    let listener = socket.listen(5)?;
    let address = listener.local_addr()?;

    let server = async {
        let (association, _peer) = listener.accept().await?;
        if let Some(NotificationOrData::Data(message)) = association.recv().await? {
            assert_eq!(&message.payload[..], b"ping");
            assert_eq!((message.stream, message.ppid), (1, 60));
            association.send(b"pong", options).await?;
        }
        std::io::Result::Ok(())
    };
    let client = async {
        let socket = Socket::new_v4(SocketToAssociation::OneToOne)?;
        let association = socket.connect(address).await?;
        association.send(b"ping", options).await?;
        if let Some(NotificationOrData::Data(message)) = association.recv().await? {
            assert_eq!(&message.payload[..], b"pong");
        }
        std::io::Result::Ok(())
    };
    let (server, client) = tokio::join!(server, client);
    Ok(server.and(client)?)
}
```

## Installation

```toml
[dependencies]
oxirush-sctp = "0.2"
tokio = { version = "1", features = ["macros", "rt"] }
```

The crate needs Linux 5.0 and Rust 1.88, or later. It has no Cargo feature.

The protocol runs in the kernel. Load it with `sudo modprobe sctp`: without
it, `Socket::new_v4` fails with "Protocol not supported".

## Which type to use

| You want | Use |
|----------|-----|
| A client | `Socket::connect`, which returns a `ConnectedSocket` |
| A server with one socket for each association | `Socket::listen`, which returns a `Listener` |
| All associations on one socket | `Socket::into_endpoint`, which returns a `OneToManyEndpoint` |
| To send many small messages from several tasks | [`driver::spawn`](https://docs.rs/oxirush-sctp/latest/oxirush_sctp/driver/), with a `ConnectedSocket` or a `OneToManyEndpoint` |

## Good to know

- Small messages can wait 200 ms. Call `options().set_nodelay(true)` to send
  them at once.
- A client that is not bound offers every address of the host to its peer.
  Call `bind` first to offer one address only.
- If a message is longer than the receive buffer of the peer, it can take
  seconds, or never arrive. Call `options().set_recv_buffer_size` on the
  receiver.
- If you drop a socket before you have read everything, messages that you sent
  can be lost. Call `close` to close without loss.

## An NGAP association

NGAP is the protocol between a 5G base station (gNB) and the core (AMF).
[`driver::spawn`](https://docs.rs/oxirush-sctp/latest/oxirush_sctp/driver/) starts two tasks for a socket. You queue
messages with the `Writer`, and take received messages from the `Reader`.

If messages come faster than the socket can send them, `send` fails with
`Overloaded`. `DriverConfig` can make it wait instead.

```rust
use oxirush_sctp::driver::{self, DriverConfig};
use oxirush_sctp::{InitParams, NotificationOrData, SendOptions, Socket, SocketToAssociation};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // The AMF listens, with four streams each way
    let socket = Socket::new_v4(SocketToAssociation::OneToOne)?;
    socket.bind("127.0.0.1:0".parse()?)?;
    socket.options().set_nodelay(true)?;
    socket
        .options()
        .set_init_params(InitParams::streams(4, 4))?;
    let listener = socket.listen(5)?;

    // The gNB connects
    let gnb = Socket::new_v4(SocketToAssociation::OneToOne)?;
    gnb.options().set_nodelay(true)?;
    gnb.options().set_init_params(InitParams::streams(4, 4))?;
    let gnb = gnb.connect(listener.local_addr()?).await?;
    let (amf, _) = listener.accept().await?;
    let status = amf.status()?;
    assert_eq!((format!("{:?}", status.state), status.outstreams), ("Established".into(), 4));

    // Each side gets a writer and a reader
    let (gnb_writer, mut gnb_reader) = driver::spawn(gnb, DriverConfig::default())?;
    let (amf_writer, mut amf_reader) = driver::spawn(amf, DriverConfig::default())?;

    // The gNB sends its setup on stream 0, then the messages of 1,000 UEs on
    // streams 1 to 3. 60 is the payload protocol identifier of NGAP
    let setup = SendOptions::new().stream(0).ppid(60);
    gnb_writer.send(b"NG SETUP REQUEST".to_vec(), setup).await?;
    for ue in 0..1000_u16 {
        let options = SendOptions::new().stream(1 + ue % 3).ppid(60);
        gnb_writer.send(ue.to_be_bytes().to_vec(), options).await?;
    }

    // The AMF counts the messages of each stream, then answers
    let mut streams = [0; 4];
    for _ in 0..1001 {
        if let Some(Ok(NotificationOrData::Data(message))) = amf_reader.recv().await {
            streams[usize::from(message.stream)] += 1;
        }
    }
    assert_eq!(streams, [1, 334, 333, 333]);
    amf_writer
        .send(b"NG SETUP RESPONSE".to_vec(), setup)
        .await?;
    if let Some(Ok(NotificationOrData::Data(message))) = gnb_reader.recv().await {
        assert_eq!(&message.payload[..], b"NG SETUP RESPONSE");
    }

    // The counters of the writer
    let overload = gnb_writer.overload();
    assert_eq!((overload.sent, overload.refused, overload.overloaded), (1001, 0, false));
    Ok(())
}
```

[`examples/server.rs`](examples/server.rs) is a server with one task for each
association.

## Notifications

Subscribe to events, and `recv` returns their notifications.

```rust
use oxirush_sctp::{
    Event, Notification, NotificationOrData, SendOptions, Socket, SocketToAssociation,
};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // The accepted associations inherit the subscriptions
    let socket = Socket::new_v4(SocketToAssociation::OneToOne)?;
    socket.bind("127.0.0.1:0".parse()?)?;
    socket.options().subscribe_events(&[Event::Association, Event::Shutdown])?;
    let listener = socket.listen(5)?;

    // The peer sends one message and closes its socket
    let peer = Socket::new_v4(SocketToAssociation::OneToOne)?;
    let peer = peer.connect(listener.local_addr()?).await?;
    peer.send(b"hello", SendOptions::new()).await?;
    drop(peer);

    let (association, _) = listener.accept().await?;
    let mut seen = Vec::new();
    while let Some(received) = association.recv().await? {
        seen.push(match received {
            NotificationOrData::Notification(Notification::AssociationChange(change)) => {
                format!("association change: {:?}", change.state)
            }
            NotificationOrData::Notification(Notification::Shutdown(_)) => {
                "the peer shuts the association down".to_string()
            }
            NotificationOrData::Data(message) => format!("{} octets", message.payload.len()),
            other => format!("{other:?}"),
        });
    }
    assert_eq!(
        seen,
        [
            "association change: CommUp",
            "5 octets",
            "the peer shuts the association down",
            "association change: ShutdownComplete",
        ],
    );
    Ok(())
}
```

## The end of an association

`recv` returns `None` when the association was shut down, and an error when it
was aborted or lost. This loop ends with the association:
`while let Some(received) = association.recv().await? { ... }`.

```rust
use oxirush_sctp::{ConnectedSocket, Listener, Socket, SocketToAssociation};
use std::time::Duration;

/// The two ends of a new association of `listener`.
async fn connected(listener: &Listener) -> std::io::Result<(ConnectedSocket, ConnectedSocket)> {
    let socket = Socket::new_v4(SocketToAssociation::OneToOne)?;
    let peer = socket.connect(listener.local_addr()?).await?;
    let (accepted, _) = listener.accept().await?;
    Ok((accepted, peer))
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let socket = Socket::new_v4(SocketToAssociation::OneToOne)?;
    socket.bind("127.0.0.1:0".parse()?)?;
    let listener = socket.listen(5)?;

    // The peer closes its socket: every call returns `None`
    let (association, peer) = connected(&listener).await?;
    drop(peer);
    for _ in 0..2 {
        assert!(association.recv().await?.is_none());
    }

    // The peer aborts: every call returns an error
    let (association, peer) = connected(&listener).await?;
    peer.options().set_linger(Some(Duration::ZERO))?;
    drop(peer);
    let end = association.recv().await.map(|_| ());
    assert_eq!(end.map_err(|error| error.kind()), Err(std::io::ErrorKind::ConnectionReset));
    Ok(())
}
```

The [documentation](https://docs.rs/oxirush-sctp/latest/oxirush_sctp/#the-end-of-an-association) lists every case.

`association.close(deadline)` closes without loss. It waits until the peer has
received everything, and returns the messages that you had not read.

## Multihoming

An association can use several addresses of each side. If a path fails, SCTP
uses another one. `bindx` binds several local addresses, and `connectx` takes
several addresses of the peer. All the addresses of one side have the same
port.

```rust
use oxirush_sctp::{BindxFlags, Socket, SocketToAssociation};
use std::net::{IpAddr, SocketAddr};
use std::time::Duration;

fn ips(addresses: &[SocketAddr]) -> Vec<IpAddr> {
    addresses.iter().map(SocketAddr::ip).collect()
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // With port 0, the kernel chooses one port for both addresses
    let server = Socket::new_v4(SocketToAssociation::OneToOne)?;
    let addresses: [SocketAddr; 2] = ["127.0.0.1:0".parse()?, "127.0.0.2:0".parse()?];
    server.bindx(&addresses, BindxFlags::Add)?;
    let listener = server.listen(5)?;
    let server_addresses = listener.local_addrs()?;

    let client = Socket::new_v4(SocketToAssociation::OneToOne)?;
    let addresses: [SocketAddr; 2] = ["127.0.0.1:0".parse()?, "127.0.0.3:0".parse()?];
    client.bindx(&addresses, BindxFlags::Add)?;
    let client = client.connectx(&server_addresses).await?;
    let id = client.status()?.assoc_id;
    let (accepted, _) = listener.accept().await?;

    let (one, two, three): (IpAddr, IpAddr, IpAddr) =
        ("127.0.0.1".parse()?, "127.0.0.2".parse()?, "127.0.0.3".parse()?);
    assert_eq!(ips(&client.local_addrs()?), [one, three]);
    assert_eq!(ips(&client.peer_addrs()?), [one, two]);
    assert_eq!(ips(&accepted.peer_addrs()?), [one, three]);
    assert_eq!(client.status()?.peer_primary.address.ip(), one);

    // Send a heartbeat on each path every second. The default is every 30 seconds
    for address in client.peer_addrs()? {
        let mut path = client.options().peer_address_params(id, address)?;
        path.heartbeat_interval = Duration::from_secs(1);
        client.options().set_peer_address_params(path)?;
        let path = client.options().peer_address_params(id, address)?;
        assert_eq!((path.heartbeat_interval, path.path_max_retrans), (Duration::from_secs(1), 5));
    }
    Ok(())
}
```

## Options and status

```rust
use oxirush_sctp::{InitParams, Socket, SocketToAssociation};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // The accepted associations inherit the options of the listener
    let socket = Socket::new_v4(SocketToAssociation::OneToOne)?;
    socket.bind("127.0.0.1:0".parse()?)?;
    let options = socket.options();
    options.set_nodelay(true)?; // send small messages at once
    options.set_init_params(InitParams::streams(4, 4))?; // four streams each way
    options.set_max_message_size(64 << 10); // discard longer messages
    let listener = socket.listen(5)?;

    let peer = Socket::new_v4(SocketToAssociation::OneToOne)?;
    let _peer = peer.connect(listener.local_addr()?).await?;
    let (association, _) = listener.accept().await?;

    let status = association.status()?;
    assert_eq!(format!("{:?}", status.state), "Established");
    assert_eq!((status.outstreams, status.instreams), (4, 4));
    let options = association.options();
    assert!(options.nodelay()?);
    assert_eq!(options.max_message_size(), 65536);
    Ok(())
}
```

For an option that the crate does not have, use the descriptor of the socket:
every type implements `AsFd`.

## One socket for many associations

```rust
use oxirush_sctp::{NotificationOrData, SendOptions, Socket, SocketToAssociation};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let socket = Socket::new_v4(SocketToAssociation::OneToMany)?;
    socket.bind("127.0.0.1:0".parse()?)?;
    let endpoint = socket.into_endpoint(5)?;

    let peer = Socket::new_v4(SocketToAssociation::OneToOne)?;
    let peer = peer.connect(endpoint.local_addr()?).await?;
    peer.send(b"ping", SendOptions::new()).await?;

    // Answer on the association of the message
    if let NotificationOrData::Data(message) = endpoint.recv().await? {
        assert_eq!(&message.payload[..], b"ping");
        endpoint.send(message.assoc_id, b"pong", SendOptions::new()).await?;
    }
    if let Some(NotificationOrData::Data(message)) = peer.recv().await? {
        assert_eq!(&message.payload[..], b"pong");
    }
    Ok(())
}
```

An endpoint can also start associations (`connect`), end them (`shutdown`,
`abort`), and move one to its own socket (`peeloff`). To learn that an
association has ended, subscribe to `Event::Association`.

## Several messages in one call

`send_many` and `recv_many` are faster for small messages. The kernel puts
several messages in one packet.

```rust
use oxirush_sctp::{NotificationOrData, SendOptions, Socket, SocketToAssociation};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let socket = Socket::new_v4(SocketToAssociation::OneToOne)?;
    socket.bind("127.0.0.1:0".parse()?)?;
    let listener = socket.listen(5)?;
    let client = Socket::new_v4(SocketToAssociation::OneToOne)?;
    let client = client.connect(listener.local_addr()?).await?;
    let (server, _) = listener.accept().await?;

    // `send_many` can take a part of the messages only: send the rest again
    let messages = [
        (&b"one"[..], SendOptions::new().stream(0).ppid(60)),
        (b"two", SendOptions::new().stream(1).ppid(60)),
        (b"three", SendOptions::new().stream(1).ppid(60)),
    ];
    let mut sent = 0;
    while sent < messages.len() {
        sent += client.send_many(&messages[sent..]).await?;
    }

    // Receive up to 64 messages in one call
    let mut received = Vec::new();
    while received.len() < messages.len() {
        server.recv_many(&mut received, 64).await?;
    }
    let data: Vec<_> = (received.iter())
        .filter_map(|item| match item {
            NotificationOrData::Data(message) => Some((&message.payload[..], message.stream)),
            _ => None,
        })
        .collect();
    assert_eq!(data, [(&b"one"[..], 0), (b"two", 1), (b"three", 1)]);
    Ok(())
}
```

## Limits

- Linux only. The crate uses the SCTP of the kernel, and does not implement the
  protocol.
- No SCTP over DTLS, which WebRTC uses.
- No SCTP authentication, partial reliability or stream reconfiguration.
- The associations of a `OneToManyEndpoint` share its buffers, so one slow
  peer can block the others. The kernel settings `net.sctp.rcvbuf_policy=1` and
  `net.sctp.sndbuf_policy=1` give each association its own space.
- An endpoint that sends to many associations is slower: a message takes 34 µs
  of CPU with 100 associations, and 11 µs with one.
  `net.sctp.sndbuf_policy=1` avoids this too.

## Performance

On an AMD Ryzen 7 5700G with Linux 7.0 and Rust 1.98.1, over the loopback
interface, at ea7c778 on 2026-10-18:

| | `send` and `recv` | `send_many` and `recv_many` |
|---|---|---|
| Messages of 200 octets, one at a time, on one thread | 8.0 µs | |
| Messages of 64 KiB, one at a time, on one thread | 35 µs | |
| Messages of 200 octets, one association, two threads | 163,000 a second, 11 µs each | 377,000 a second, 4.2 µs each |
| Messages of 200 octets, 1,000 connected sockets to one endpoint | 185,000 a second, 10 µs each | 349,000 a second, 4.5 µs each |
| Messages of 200 octets, one endpoint to 100 associations (see [Limits](#limits)) | 54,000 a second, 34 µs each | 56,000 a second, 33 µs each |

The time of a message is the CPU time of the process, with the work of the
kernel. The [driver](https://docs.rs/oxirush-sctp/latest/oxirush_sctp/driver/)
is about as fast as `send_many`. [`benches/`](benches/README.md) has all the
figures and the commands.

### Against other implementations

The same machine and the same build, against a C program and four crates:
tokio-sctp 0.2.0, async-sctp 1.0.0, lksctp 0.1.0 and sctp-rs 0.3.1. A ratio
below 1 means that the other implementation is faster. "About the same" means
within 10 %.

| Loop, 200 octets | This crate | Other / this crate |
|---|---|---|
| Ping-pong | 7,999 ns | C and the four crates: about the same |
| One association, two threads | 7,118 ns | C and the four crates: about the same |
| The same, 64 messages a call (`send_many`, `recv_many`) | 2,713 ns | C with `sendmmsg` and `recvmmsg`: 0.84x |

The kernel takes most of the time. To run the comparison:

```sh
CPUS=2,3 ROUNDS=3 benches/compare.sh
```

## Tests and fuzzing

```sh
sudo modprobe sctp
cargo test
```

The tests use the loopback interface. CI also fuzzes the code that reads what
the kernel returns.

## Contributing

Add a test for what you change, and sign off your commits (`git commit -s`).
By contributing you agree to the
[Developer Certificate of Origin](https://developercertificate.org/). To report
a vulnerability, see [SECURITY.md](SECURITY.md).

## The OxiRush family

- [oxirush-utils](https://github.com/linouxis9/oxirush-utils): 3GPP identities and JSON trees.
- [oxirush-aper](https://github.com/linouxis9/oxirush-aper): the aligned PER codec of NGAP and S1AP.
- [oxirush-nas](https://github.com/linouxis9/oxirush-nas): the NAS messages of 5G and 4G.
- [oxirush-security](https://github.com/linouxis9/oxirush-security): NAS security, AKA and key derivation.
- [oxirush-ngap](https://github.com/linouxis9/oxirush-ngap): NGAP, between a gNB and an AMF.
- [oxirush-s1ap](https://github.com/linouxis9/oxirush-s1ap): S1AP, between an eNB and an MME.
- [oxirush-gtp-u](https://github.com/linouxis9/oxirush-gtp-u): GTP-U tunnels and a test UPF.
- [oxirush-pfcp](https://github.com/linouxis9/oxirush-pfcp): PFCP, between an SMF and a UPF.
- [oxirush-sctp](https://github.com/linouxis9/oxirush-sctp): SCTP sockets for NGAP and S1AP.

## License

Licensed under the Apache License, Version 2.0, or the MIT License, at your
option: see [LICENSE-APACHE](LICENSE-APACHE) and [LICENSE-MIT](LICENSE-MIT).

oxirush-sctp started as a fork of [sctp-rs](https://github.com/gabhijit/ellora).
