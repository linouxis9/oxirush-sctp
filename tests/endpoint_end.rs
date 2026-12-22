#![cfg(target_os = "linux")]
//! What the sends of an endpoint return when the association that they go to ends while they
//! wait for room in the send buffer. No task receives, unless a test says so.

mod namespace;

use oxirush_sctp::*;
use std::os::fd::AsRawFd;
use std::sync::Arc;
use std::time::Duration;

/// The longest wait of a test, whatever the load of the machine.
const WAIT: Duration = Duration::from_secs(10);

/// An endpoint with a send buffer of 8 KiB.
fn endpoint() -> Arc<OneToManyEndpoint> {
    let socket = Socket::new_v4(SocketToAssociation::OneToMany).unwrap();
    socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let options = socket.options();
    options.set_nodelay(true).unwrap();
    options.set_send_buffer_size(8192).unwrap();
    Arc::new(socket.into_endpoint(5).unwrap())
}

/// A new peer of `endpoint`, with a receive buffer of 8 KiB, and the ID of the association.
async fn peer_of(endpoint: &OneToManyEndpoint) -> (ConnectedSocket, AssociationId) {
    let peer = Socket::new_v4(SocketToAssociation::OneToOne).unwrap();
    peer.options().set_recv_buffer_size(8192).unwrap();
    let peer = peer.connect(endpoint.local_addr().unwrap()).await.unwrap();
    peer.send(b"hello", SendOptions::new()).await.unwrap();
    loop {
        if let NotificationOrData::Data(hello) = endpoint.recv().await.unwrap() {
            assert_eq!(hello.payload, b"hello");
            return (peer, hello.assoc_id);
        }
    }
}

fn abort(peer: ConnectedSocket) {
    peer.options().set_linger(Some(Duration::ZERO)).unwrap();
}

/// Sends one message in the way of `kind`: `send`, `send_many` or `poll_send`.
async fn send_by(
    kind: usize,
    endpoint: &OneToManyEndpoint,
    association: AssociationId,
) -> std::io::Result<()> {
    let (payload, options) = (&[7; 1000], SendOptions::new());
    match kind {
        0 => endpoint.send(association, payload, options).await,
        1 => {
            let messages = [(association, &payload[..], options)];
            endpoint.send_many(&messages).await.map(|_| ())
        }
        _ => {
            let poll = |cx: &mut std::task::Context<'_>| {
                endpoint.poll_send(cx, association, payload, options)
            };
            std::future::poll_fn(poll).await
        }
    }
}

/// Sends until the send buffer is full and stays full: the peer reads nothing.
async fn fill(endpoint: &OneToManyEndpoint, association: AssociationId) {
    let mut waits = 0;
    while waits < 3 {
        let sent = send_by(0, endpoint, association);
        match tokio::time::timeout(Duration::from_millis(250), sent).await {
            Ok(sent) => {
                sent.unwrap();
                waits = 0;
            }
            Err(_) => waits += 1,
        }
    }
}

type Sender = tokio::task::JoinHandle<std::io::Result<()>>;

/// Three tasks that each wait to send in one of the three ways.
async fn waiting(endpoint: &Arc<OneToManyEndpoint>, association: AssociationId) -> Vec<Sender> {
    fill(endpoint, association).await;
    let senders: Vec<_> = (0..3)
        .map(|kind| {
            let endpoint = endpoint.clone();
            tokio::spawn(async move { send_by(kind, &endpoint, association).await })
        })
        .collect();
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(senders.iter().all(|sender| !sender.is_finished()));
    senders
}

/// Each of `senders` ends with a broken pipe.
async fn end(senders: Vec<Sender>, why: &str) {
    for (kind, sender) in senders.into_iter().enumerate() {
        let sent = tokio::time::timeout(WAIT, sender).await;
        let sent = sent.unwrap_or_else(|_| panic!("send {kind} still waits after {why}"));
        let error = sent.unwrap().unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::BrokenPipe, "{why}");
    }
}

/// The peer shuts its association down. A send at a full buffer fails at once, whether it began
/// to wait before that or begins after it: on the endpoint, and on a socket that `peeloff`
/// gave. Nobody receives. The peer, which has read nothing, then receives each message that a
/// send accepted.
#[tokio::test]
async fn a_shutdown_by_the_peer_ends_a_send_at_a_full_buffer() {
    for (peeled, waits) in [(false, true), (false, false), (true, true), (true, false)] {
        let endpoint = endpoint();
        let (peer, association) = peer_of(&endpoint).await;
        let socket = peeled.then(|| endpoint.peeloff(association).unwrap());
        let shuts_down = || match &socket {
            Some(socket) => socket.status().unwrap().state == ConnState::ShutdownReceived,
            None => endpoint.status(association).unwrap().state == ConnState::ShutdownReceived,
        };
        let payload = &[7; 1000][..];
        let send = async |kind| match &socket {
            None => send_by(kind, &endpoint, association).await,
            Some(socket) if kind == 0 => socket.send(payload, SendOptions::new()).await,
            Some(socket) => {
                let messages = [(payload, SendOptions::new())];
                socket.send_many(&messages).await.map(|_| ())
            }
        };
        let (mut full, mut accepted) = (0, 0);
        while full < 3 {
            match tokio::time::timeout(Duration::from_millis(250), send(0)).await {
                Ok(sent) => {
                    sent.unwrap();
                    (full, accepted) = (0, accepted + 1);
                }
                Err(_) => full += 1,
            }
        }
        let shutdown = async {
            if waits {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            peer.shutdown(std::net::Shutdown::Write).unwrap();
        };
        let sends = async {
            while !waits && !shuts_down() {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            tokio::join!(send(0), send(1), send(2))
        };
        let both = tokio::time::timeout(WAIT, async { tokio::join!(sends, shutdown) }).await;
        let ((first, second, third), ()) =
            both.unwrap_or_else(|_| panic!("peeled {peeled}, waits {waits}: no end"));
        for sent in [first, second, third] {
            assert_eq!(sent.unwrap_err().kind(), std::io::ErrorKind::BrokenPipe);
        }
        let mut received = 0;
        while let Some(message) = tokio::time::timeout(WAIT, peer.recv())
            .await
            .unwrap()
            .unwrap()
        {
            received += usize::from(matches!(message, NotificationOrData::Data(_)));
        }
        assert_eq!(received, accepted, "peeled {peeled}, waits {waits}");
    }
}

/// Linux gives the notification of a shutdown late while a long message of another peer arrives in
/// parts and nobody receives. A send that begins to wait after the shutdown fails all the same.
#[tokio::test]
async fn a_send_fails_after_a_shutdown_that_linux_does_not_tell() {
    let endpoint = endpoint();
    endpoint.options().set_recv_buffer_size(100_000).unwrap();
    let (peer, association) = peer_of(&endpoint).await;
    let (other, _) = peer_of(&endpoint).await;
    // The endpoint has no room for the whole message, so it is readable once a part has come
    let long = tokio::spawn(async move {
        let sent = other.send(&[7; 150_000], SendOptions::new()).await;
        (other, sent)
    });
    let mut readable = libc::pollfd {
        fd: endpoint.as_raw_fd(),
        events: libc::POLLIN,
        revents: 0,
    };
    // Safety: `readable` is one valid `pollfd`.
    while unsafe { libc::poll(&mut readable, 1, 0) } == 0 {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    fill(&endpoint, association).await;
    peer.shutdown(std::net::Shutdown::Write).unwrap();
    while endpoint.status(association).unwrap().state != ConnState::ShutdownReceived {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    for kind in 0..3 {
        let sent = tokio::time::timeout(WAIT, send_by(kind, &endpoint, association)).await;
        let sent = sent.unwrap_or_else(|_| panic!("send {kind}: no end"));
        assert_eq!(sent.unwrap_err().kind(), std::io::ErrorKind::BrokenPipe);
    }
    let received = tokio::time::timeout(WAIT, endpoint.recv()).await.unwrap();
    let NotificationOrData::Data(message) = received.unwrap() else {
        panic!("not a message");
    };
    assert_eq!(message.payload.len(), 150_000);
    long.await.unwrap().1.unwrap();
}

/// The crate subscribes an endpoint to `Event::Shutdown` for itself. A caller who subscribed
/// gets the notification once, after the messages that the peer sent before it. Another caller
/// does not get it, nor one who has unsubscribed.
#[tokio::test]
async fn a_shutdown_by_the_peer_is_passed_on_to_a_caller_who_asked() {
    for (asked, peeled) in [
        (1, false),
        (0, false),
        (2, false),
        (1, true),
        (0, true),
        (2, true),
    ] {
        let endpoint = endpoint();
        let events = [Event::Shutdown];
        if asked > 0 {
            endpoint.options().subscribe_events(&events).unwrap();
        }
        if asked > 1 {
            endpoint.options().unsubscribe_events(&events).unwrap();
        }
        let (peer, association) = peer_of(&endpoint).await;
        let socket = peeled.then(|| endpoint.peeloff(association).unwrap());
        for index in 0..3 {
            peer.send(&[index], SendOptions::new()).await.unwrap();
        }
        peer.shutdown(std::net::Shutdown::Write).unwrap();
        while peer.status().is_ok() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        // The message of another peer comes after everything of this one
        let last = Socket::new_v4(SocketToAssociation::OneToOne).unwrap();
        let last = last.connect(endpoint.local_addr().unwrap()).await.unwrap();
        last.send(b"last", SendOptions::new()).await.unwrap();
        let mut seen = Vec::new();
        loop {
            let received = async {
                match &socket {
                    Some(socket) => socket.recv().await.unwrap(),
                    None => Some(endpoint.recv().await.unwrap()),
                }
            };
            match tokio::time::timeout(WAIT, received).await.unwrap() {
                None => break,
                Some(NotificationOrData::Data(message)) if message.payload == b"last" => break,
                Some(NotificationOrData::Data(message)) => seen.push(message.payload[0]),
                Some(NotificationOrData::Notification(Notification::Shutdown(shutdown))) => {
                    assert_eq!(shutdown.assoc_id, association);
                    seen.push(100);
                }
                Some(other) => panic!("{other:?}"),
            }
        }
        let expected: &[u8] = if asked == 1 {
            &[0, 1, 2, 100]
        } else {
            &[0, 1, 2]
        };
        assert_eq!(seen, expected, "asked {asked}, peeled {peeled}");
    }
}

/// The octets that Linux keeps for `endpoint` until a task receives.
fn unread(endpoint: &OneToManyEndpoint) -> u32 {
    let mut memory = [0_u32; 9];
    let mut length = size_of_val(&memory) as libc::socklen_t;
    // Safety: `memory` has room for the `length` octets that the call may write.
    let result = unsafe {
        libc::getsockopt(
            endpoint.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_MEMINFO,
            memory.as_mut_ptr().cast(),
            &mut length,
        )
    };
    assert_eq!(result, 0, "{}", std::io::Error::last_os_error());
    memory[0]
}

/// An endpoint that only sends need not receive if its peers send nothing: Linux keeps nothing
/// for it. The notifications of the associations that come and go would fill the receive buffer,
/// and Linux then drops the packets of new peers.
#[tokio::test]
async fn an_endpoint_that_only_sends_leaves_nothing_unread() {
    for asked in [false, true] {
        let endpoint = endpoint();
        if asked {
            let events = [Event::Association, Event::Shutdown];
            endpoint.options().subscribe_events(&events).unwrap();
            endpoint.options().unsubscribe_events(&events).unwrap();
        }
        let listener = Socket::new_v4(SocketToAssociation::OneToOne).unwrap();
        listener.bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let listener = listener.listen(5).unwrap();
        let address = listener.local_addr().unwrap();
        for _ in 0..3 {
            let sent = endpoint.send_to(address, b"hello", SendOptions::new());
            sent.await.unwrap();
            let (peer, _) = listener.accept().await.unwrap();
            assert!(peer.recv().await.unwrap().is_some());
            peer.close(WAIT).await.unwrap();
        }
        assert_eq!(unread(&endpoint), 0, "asked {asked}");
    }
}

/// Each association has a send buffer of its own with `net.sctp.sndbuf_policy=1`, and Linux does not
/// say when one has room again while another is full: the sends to a peer that reads go on.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore]
async fn a_full_peer_in_network_namespace_leaves_the_others() {
    if !namespace::is_own() {
        return;
    }
    let endpoint = endpoint();
    let (_full, association) = peer_of(&endpoint).await;
    fill(&endpoint, association).await;
    let mut readers = Vec::new();
    for kind in 0..3 {
        let (peer, association) = peer_of(&endpoint).await;
        readers.push(tokio::spawn(async move {
            let mut received = 0;
            while received < 100 {
                let message = peer.recv().await.unwrap().unwrap();
                received += usize::from(matches!(message, NotificationOrData::Data(_)));
            }
        }));
        for _ in 0..100 {
            let sent = tokio::time::timeout(WAIT, send_by(kind, &endpoint, association)).await;
            sent.expect("a send to a peer that reads waits").unwrap();
        }
    }
    let endpoint = Arc::into_inner(endpoint).unwrap();
    let (peer, association) = peer_of(&endpoint).await;
    let (writer, _reader) = driver::spawn(endpoint, driver::DriverConfig::default()).unwrap();
    for _ in 0..100 {
        let sent = writer.send(association, vec![7; 1000], SendOptions::new());
        sent.await.unwrap();
    }
    readers.push(tokio::spawn(async move {
        for _ in 0..100 {
            peer.recv().await.unwrap().unwrap();
        }
    }));
    for reader in readers {
        let read = tokio::time::timeout(WAIT, reader).await;
        read.expect("a peer that reads waits for its messages")
            .unwrap();
    }
}

#[test]
fn a_full_peer_leaves_the_others_with_a_buffer_for_each() {
    namespace::run(
        "a_full_peer_in_network_namespace_leaves_the_others",
        "sysctl -qw net.sctp.sndbuf_policy=1",
    );
}

/// A send may wait on another runtime than the one of its endpoint. When that ends, the sends that
/// wait on the first one do not block its thread, and still hear of the end of the association.
#[test]
fn the_end_of_another_runtime_leaves_the_sends_that_wait() {
    let new = || {
        let mut runtime = tokio::runtime::Builder::new_current_thread();
        runtime.enable_all().build().unwrap()
    };
    let (own, other) = (new(), new());
    let (endpoint, peer, association) = own.block_on(async {
        let endpoint = endpoint();
        let (peer, association) = peer_of(&endpoint).await;
        (endpoint, peer, association)
    });
    // The first send that finds no room waits here
    other.block_on(fill(&endpoint, association));
    drop(other);
    let (done, finished) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        own.block_on(async {
            let senders = waiting(&endpoint, association).await;
            abort(peer);
            end(senders, "an abort by the peer").await;
        });
        done.send(()).unwrap();
    });
    let finished = finished.recv_timeout(2 * WAIT);
    finished.expect("the thread of the runtime is blocked, or the sends failed");
}

/// The peer aborts its association, the only one of the endpoint: Linux does not say that the
/// socket is writable. The endpoint sends to a new peer after that.
#[tokio::test]
async fn an_abort_ends_the_sends_that_wait() {
    let endpoint = endpoint();
    let (peer, association) = peer_of(&endpoint).await;
    let senders = waiting(&endpoint, association).await;
    abort(peer);
    end(senders, "an abort by the peer").await;
    let listener = Socket::new_v4(SocketToAssociation::OneToOne).unwrap();
    listener.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let listener = listener.listen(1).unwrap();
    let address = listener.local_addr().unwrap();
    let sent = endpoint.send_to(address, b"hello", SendOptions::new());
    let sent = tokio::time::timeout(WAIT, sent).await;
    sent.expect("a send to a new peer waits").unwrap();
}

/// A caller who subscribes to the same events and unsubscribes leaves the crate its own: the sends
/// that wait still end.
#[tokio::test]
async fn an_unsubscribed_event_still_ends_the_sends_that_wait() {
    let endpoint = endpoint();
    let (peer, association) = peer_of(&endpoint).await;
    let senders = waiting(&endpoint, association).await;
    let events = [Event::Association, Event::Shutdown];
    endpoint.options().subscribe_events(&events).unwrap();
    endpoint.options().unsubscribe_events(&events).unwrap();
    abort(peer);
    end(senders, "an abort by the peer").await;
}

/// An abort while the threads of the runtime are busy, which look at the socket at any point
/// of it.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn an_abort_ends_the_sends_that_wait_whenever_the_runtime_looks() {
    let busy: Vec<_> = (0..2)
        .map(|_| {
            tokio::spawn(async {
                loop {
                    tokio::task::yield_now().await;
                }
            })
        })
        .collect();
    for round in 0..100 {
        let endpoint = endpoint();
        let (peer, association) = peer_of(&endpoint).await;
        let senders: Vec<_> = [0, 1, 2, 0]
            .into_iter()
            .map(|kind| {
                let endpoint = endpoint.clone();
                tokio::spawn(
                    async move { while send_by(kind, &endpoint, association).await.is_ok() {} },
                )
            })
            .collect();
        tokio::time::sleep(Duration::from_millis(5)).await;
        abort(peer);
        for sender in senders {
            let ended = tokio::time::timeout(WAIT, sender).await;
            ended.unwrap_or_else(|_| panic!("round {round}")).unwrap();
        }
    }
    for task in busy {
        task.abort();
    }
}

/// This side ends the association, or gives it a socket of its own.
#[tokio::test]
async fn what_this_side_does_with_the_association_ends_the_sends_that_wait() {
    for what in ["shutdown", "abort", "peeloff"] {
        let endpoint = endpoint();
        let (_peer, association) = peer_of(&endpoint).await;
        let senders = waiting(&endpoint, association).await;
        let mut peeled = None;
        match what {
            "shutdown" => endpoint.shutdown(association).unwrap(),
            "abort" => endpoint.abort(association, b"").unwrap(),
            _ => peeled = Some(endpoint.peeloff(association).unwrap()),
        }
        end(senders, what).await;
        drop(peeled);
    }
}

/// The crate subscribes to the association changes for itself: neither the endpoint nor a
/// socket peeled off from it passes them on, until the caller subscribes to them.
#[tokio::test]
async fn the_association_changes_of_the_crate_are_not_passed_on() {
    let endpoint = endpoint();
    let (peer, association) = peer_of(&endpoint).await;
    let peeled = endpoint.peeloff(association).unwrap();
    drop(peer);
    let ended = tokio::time::timeout(WAIT, peeled.recv()).await;
    assert!(matches!(ended.unwrap(), Ok(None)));

    let (peer, _) = peer_of(&endpoint).await;
    drop(peer);
    let (peer, _) = peer_of(&endpoint).await;
    let changes = &[Event::Association];
    endpoint.options().subscribe_events(changes).unwrap();
    abort(peer);
    let received = tokio::time::timeout(WAIT, endpoint.recv()).await;
    let NotificationOrData::Notification(Notification::AssociationChange(change)) =
        received.unwrap().unwrap()
    else {
        panic!("not a change of the association");
    };
    assert_eq!(change.state, AssocChangeState::CommLost);

    // A socket peeled off from it has the subscription, until it is taken back
    let (peer, association) = peer_of(&endpoint).await;
    let peeled = endpoint.peeloff(association).unwrap();
    endpoint.options().unsubscribe_events(changes).unwrap();
    drop(peer);
    let received = tokio::time::timeout(WAIT, peeled.recv()).await;
    assert!(matches!(
        received.unwrap().unwrap(),
        Some(NotificationOrData::Notification(_))
    ));
    let (peer, association) = peer_of(&endpoint).await;
    let peeled = endpoint.peeloff(association).unwrap();
    drop(peer);
    let ended = tokio::time::timeout(WAIT, peeled.recv()).await;
    assert!(matches!(ended.unwrap(), Ok(None)));
}
