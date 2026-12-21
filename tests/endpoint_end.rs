#![cfg(target_os = "linux")]
//! What the sends of an endpoint return when the association that they go to ends while they
//! wait for room in the send buffer. No task receives, unless a test says so.

use oxirush_sctp::*;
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

/// The peer shut its association down and reads nothing. A send that finds no room after that
/// fails at once: on the endpoint, and on a socket that `peeloff` gave.
#[tokio::test]
async fn a_send_at_a_full_buffer_fails_after_a_shutdown_by_the_peer() {
    for peeled in [false, true] {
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
        let mut waits = 0;
        while waits < 3 {
            match tokio::time::timeout(Duration::from_millis(250), send(0)).await {
                Ok(sent) => sent.unwrap(),
                Err(_) => waits += 1,
            }
        }
        peer.shutdown(std::net::Shutdown::Write).unwrap();
        while !shuts_down() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        for kind in 0..3 {
            let sent = tokio::time::timeout(WAIT, send(kind)).await;
            let sent = sent.unwrap_or_else(|_| panic!("send {kind}, peeled {peeled}: no end"));
            assert_eq!(sent.unwrap_err().kind(), std::io::ErrorKind::BrokenPipe);
        }
    }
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

/// The same while the threads of the runtime are busy, which look at the socket at any point
/// of the abort.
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
