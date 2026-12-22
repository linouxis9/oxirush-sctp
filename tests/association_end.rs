#![cfg(target_os = "linux")]
//! How an association ends on a `ConnectedSocket`, whichever call learns of it first, and
//! what every later call returns: one test for each row of the table of the documentation.
//! No call waits for an association that is gone.

mod namespace;

use oxirush_sctp::*;
use std::net::Shutdown;
use std::os::fd::{AsFd, AsRawFd};
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;

/// The longest wait of a test, whatever the load of the machine.
const WAIT: Duration = Duration::from_secs(10);

async fn pair() -> (ConnectedSocket, ConnectedSocket) {
    pair_with_buffers(None).await
}

/// `pair` with a send buffer and a receive buffer of `octets`.
async fn pair_with_buffers(octets: Option<usize>) -> (ConnectedSocket, ConnectedSocket) {
    let socket = Socket::new_v4(SocketToAssociation::OneToOne).unwrap();
    socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let client = Socket::new_v4(SocketToAssociation::OneToOne).unwrap();
    if let Some(octets) = octets {
        socket.options().set_recv_buffer_size(octets).unwrap();
        client.options().set_send_buffer_size(octets).unwrap();
        client.options().set_nodelay(true).unwrap();
    }
    let listener = socket.listen(1).unwrap();
    let client = client
        .connect(listener.local_addr().unwrap())
        .await
        .unwrap();
    let (peer, _) = listener.accept().await.unwrap();
    (client, peer)
}

/// Sends until the send buffer is full and stays full: the peer reads nothing.
async fn fill(socket: &ConnectedSocket) {
    let mut waits = 0;
    while waits < 3 {
        let sent = socket.send(&[7; 1000], SendOptions::new());
        match tokio::time::timeout(Duration::from_millis(250), sent).await {
            Ok(sent) => {
                sent.unwrap();
                waits = 0;
            }
            Err(_) => waits += 1,
        }
    }
}

/// Sends one message in the way of `kind`: `send`, `send_many` or `poll_send`.
async fn send_by(kind: usize, socket: &ConnectedSocket) -> std::io::Result<()> {
    let options = SendOptions::new();
    match kind {
        0 => socket.send(b"late", options).await,
        1 => socket.send_many(&[(b"late", options)]).await.map(|_| ()),
        _ => std::future::poll_fn(|cx| socket.poll_send(cx, b"late", options)).await,
    }
}

/// Receives everything until the end, in the way of `kind`: `recv`, `recv_many` or
/// `poll_recv`. The payloads, and the error number of the end if the association was not shut
/// down.
async fn recv_all(kind: usize, socket: &ConnectedSocket) -> (Vec<Vec<u8>>, Option<i32>) {
    let mut received = Vec::new();
    let end = tokio::time::timeout(WAIT, async {
        loop {
            let one = match kind {
                0 => socket.recv().await,
                1 => match socket.recv_many(&mut received, 8).await {
                    Ok(0) => Ok(None),
                    Ok(_) => continue,
                    Err(error) => Err(error),
                },
                _ => std::future::poll_fn(|cx| socket.poll_recv(cx)).await,
            };
            match one {
                Ok(Some(one)) => received.push(one),
                Ok(None) => return None,
                Err(error) => return error.raw_os_error(),
            }
        }
    });
    let end = end.await.expect("receive waits after the end");
    let payloads = received
        .into_iter()
        .filter_map(|received| match received {
            NotificationOrData::Data(message) => Some(message.payload),
            _ => None,
        })
        .collect();
    (payloads, end)
}

/// Closes `socket` with an abort of its association.
fn abort(socket: ConnectedSocket) {
    socket.options().set_linger(Some(Duration::ZERO)).unwrap();
}

/// Waits until the peer has acknowledged everything that `socket` sent.
async fn arrived(socket: &ConnectedSocket) {
    loop {
        let status = socket.status().unwrap();
        if (status.unacked_data, status.pending_data) == (0, 0) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// Runs `test` on a runtime of one thread, and fails if it takes more than 20 s. A task that
/// blocks the runtime cannot end the test by a timeout of Tokio.
fn on_one_thread<F: Future<Output = ()>>(test: impl FnOnce() -> F + Send + 'static) {
    let (done, finished) = std::sync::mpsc::channel();
    let thread = std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(test());
        let _ = done.send(());
    });
    match finished.recv_timeout(Duration::from_secs(20)) {
        Err(std::sync::mpsc::RecvTimeoutError::Timeout) => panic!("the runtime is blocked"),
        _ => {
            if let Err(panic) = thread.join() {
                std::panic::resume_unwind(panic);
            }
        }
    }
}

type Received = std::io::Result<Option<NotificationOrData>>;

async fn recv(socket: &ConnectedSocket) -> Received {
    tokio::time::timeout(Duration::from_secs(2), socket.recv())
        .await
        .expect("receive waited for an association that has ended")
}

async fn send(socket: &ConnectedSocket) -> std::io::Result<()> {
    tokio::time::timeout(
        Duration::from_secs(2),
        socket.send(b"late", SendOptions::new()),
    )
    .await
    .expect("send waited for an association that has ended")
}

fn is_end(received: &Received) -> bool {
    matches!(received, Ok(None))
}

fn error_number(received: Received) -> Option<i32> {
    received.unwrap_err().raw_os_error()
}

fn is_change(received: &Received, state: AssocChangeState) -> bool {
    matches!(
        received,
        Ok(Some(NotificationOrData::Notification(Notification::AssociationChange(change))))
            if change.state == state
    )
}

/// Send until a send fails: the error that Linux gives the call that is there.
async fn send_until_it_fails(socket: &ConnectedSocket) -> std::io::Error {
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if let Err(error) = socket.send(b"downlink", SendOptions::new().ppid(60)).await {
                return error;
            }
            tokio::time::sleep(Duration::from_micros(50)).await;
        }
    })
    .await
    .expect("a send to an association that has ended fails")
}

/// The peer shut the association down, and `recv` is the first to learn of it: `None` at
/// each call, and a broken pipe for a send.
#[tokio::test]
async fn a_shutdown_by_the_peer_is_the_end_for_receive_and_a_broken_pipe_for_send() {
    let (client, peer) = pair().await;
    drop(client);
    for _ in 0..3 {
        assert!(is_end(&recv(&peer).await));
    }
    for _ in 0..2 {
        assert_eq!(
            send(&peer).await.unwrap_err().kind(),
            std::io::ErrorKind::BrokenPipe
        );
    }
    assert!(is_end(&recv(&peer).await));
}

/// The peer shut the association down, and a send is the first to learn of it: `recv`
/// still gives what the peer had sent, then `None`, and does not wait.
#[tokio::test]
async fn a_shutdown_by_the_peer_that_a_send_sees_first_is_the_end_for_receive() {
    let (client, peer) = pair().await;
    client
        .send(b"last words", SendOptions::new())
        .await
        .unwrap();
    drop(client);
    let error = send_until_it_fails(&peer).await;
    assert_eq!(error.kind(), std::io::ErrorKind::BrokenPipe, "{error}");
    let received = recv(&peer).await;
    assert!(
        matches!(&received, Ok(Some(NotificationOrData::Data(message))) if message.payload == b"last words"),
        "{received:?}"
    );
    for _ in 0..3 {
        assert!(is_end(&recv(&peer).await));
    }
    assert_eq!(
        send(&peer).await.unwrap_err().kind(),
        std::io::ErrorKind::BrokenPipe
    );
}

/// The peer aborted, and `recv` is the first to learn of it: the same error at each call
/// of `recv` and of `send`.
#[tokio::test]
async fn an_abort_by_the_peer_is_the_same_error_on_every_call() {
    let (client, peer) = pair().await;
    abort(client);
    for _ in 0..3 {
        let error = recv(&peer).await.unwrap_err();
        assert_eq!(error.raw_os_error(), Some(libc::ECONNRESET));
        assert_eq!(error.kind(), std::io::ErrorKind::ConnectionReset);
    }
    for _ in 0..2 {
        assert_eq!(
            send(&peer).await.unwrap_err().raw_os_error(),
            Some(libc::ECONNRESET)
        );
    }
}

/// The peer aborted, and a send is the first to learn of it, which takes the error that
/// Linux has for the socket: `recv` returns that error, at once and at each call. It
/// waited forever.
#[tokio::test]
async fn an_abort_that_a_send_sees_first_is_the_same_error_for_receive() {
    let (client, peer) = pair().await;
    abort(client);
    let error = send_until_it_fails(&peer).await;
    assert_eq!(error.raw_os_error(), Some(libc::ECONNRESET), "{error}");
    // The next send too: the association is gone, which Linux tells the first call alone
    assert_eq!(
        send(&peer).await.unwrap_err().raw_os_error(),
        Some(libc::ECONNRESET)
    );
    for _ in 0..3 {
        assert_eq!(error_number(recv(&peer).await), Some(libc::ECONNRESET));
    }
    assert_eq!(
        send(&peer).await.unwrap_err().raw_os_error(),
        Some(libc::ECONNRESET)
    );
}

/// The same with association events: the notification of the loss, which `recv` still
/// returns after a send has learned of the end, and then the error.
#[tokio::test]
async fn an_abort_with_association_events_is_a_notification_then_the_error() {
    for send_first in [false, true] {
        let (client, peer) = pair().await;
        peer.options()
            .subscribe_events(&[Event::Association])
            .unwrap();
        abort(client);
        if send_first {
            send_until_it_fails(&peer).await;
        }
        let received = recv(&peer).await;
        assert!(
            is_change(&received, AssocChangeState::CommLost),
            "{received:?}"
        );
        if let Ok(Some(NotificationOrData::Notification(Notification::AssociationChange(change)))) =
            received
        {
            // A user-initiated abort
            assert_eq!(change.cause, 12);
        }
        // The notification is the end: a send after it has the error
        assert_eq!(
            send(&peer).await.unwrap_err().raw_os_error(),
            Some(libc::ECONNRESET)
        );
        for _ in 0..2 {
            assert_eq!(error_number(recv(&peer).await), Some(libc::ECONNRESET));
        }
    }
}

/// The receive loop of a server and a task that sends, as the review ran them: the peer
/// aborts while the receiving task is busy, or while it waits in `recv`, with association
/// events or without. The receive loop ends each time.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_receive_loop_ends_after_an_abort_that_the_sending_task_saw() {
    for (subscribed, busy) in [(false, false), (true, false), (false, true), (true, true)] {
        for trial in 0..20_u64 {
            let (app, peer) = pair().await;
            if subscribed {
                app.options()
                    .subscribe_events(&[Event::Association])
                    .unwrap();
            }
            let app = Arc::new(app);
            let receiver = {
                let app = app.clone();
                tokio::spawn(async move {
                    if busy {
                        tokio::time::sleep(Duration::from_millis(30)).await;
                    }
                    loop {
                        match app.recv().await {
                            Err(error) => return Some(error.kind()),
                            Ok(None) => return None,
                            Ok(Some(_)) => {}
                        }
                    }
                })
            };
            let sender = {
                let app = app.clone();
                tokio::spawn(async move {
                    loop {
                        let options = SendOptions::new().ppid(60);
                        if let Err(error) = app.send(b"downlink NAS transport", options).await {
                            return error.raw_os_error();
                        }
                        tokio::time::sleep(Duration::from_micros(20)).await;
                    }
                })
            };
            tokio::time::sleep(Duration::from_micros(500 + (trial * 37) % 1500)).await;
            // The peer never read what it was sent: a zero linger aborts.
            abort(peer);
            let sent = tokio::time::timeout(Duration::from_secs(2), sender)
                .await
                .expect("the sending task learns of the abort")
                .unwrap();
            assert_eq!(sent, Some(libc::ECONNRESET));
            let ended = tokio::time::timeout(Duration::from_secs(2), receiver)
                .await
                .unwrap_or_else(|_| {
                    panic!(
                        "the receive loop still waits 2 s after the abort (events: \
                         {subscribed}, busy: {busy}, trial {trial})"
                    )
                })
                .unwrap();
            assert_eq!(ended, Some(std::io::ErrorKind::ConnectionReset));
        }
    }
}

/// The peer was dropped with a message that it had not read: Linux aborts the association
/// then, and this side sees an abort.
#[tokio::test]
async fn a_peer_dropped_with_an_unread_message_is_an_abort() {
    let (client, peer) = pair().await;
    peer.send(b"never read", SendOptions::new()).await.unwrap();
    // Let the message arrive before its reader goes.
    tokio::time::sleep(Duration::from_millis(50)).await;
    drop(client);
    for _ in 0..2 {
        assert_eq!(error_number(recv(&peer).await), Some(libc::ECONNRESET));
    }
}

/// This side shut the association down for writing: `recv` returns what the peer had
/// still sent, then `None` once the peer has answered, and a send is a broken pipe.
#[tokio::test]
async fn a_write_shutdown_ends_receive_when_it_is_complete() {
    let (client, peer) = pair().await;
    peer.send(b"last words", SendOptions::new()).await.unwrap();
    client.shutdown(Shutdown::Write).unwrap();
    assert_eq!(
        send(&client).await.unwrap_err().kind(),
        std::io::ErrorKind::BrokenPipe
    );
    let received = recv(&client).await;
    assert!(
        matches!(&received, Ok(Some(NotificationOrData::Data(message))) if message.payload == b"last words"),
        "{received:?}"
    );
    // The peer learns of it and its side ends too.
    assert!(is_end(&recv(&peer).await));
    for _ in 0..3 {
        assert!(is_end(&recv(&client).await));
    }
}

#[tokio::test]
async fn a_write_shutdown_with_association_events_ends_after_its_notification() {
    let (client, _peer) = pair().await;
    client
        .options()
        .subscribe_events(&[Event::Association])
        .unwrap();
    client.shutdown(Shutdown::Write).unwrap();
    let received = recv(&client).await;
    assert!(
        is_change(&received, AssocChangeState::ShutdownComplete),
        "{received:?}"
    );
    for _ in 0..2 {
        assert!(is_end(&recv(&client).await));
    }
}

#[tokio::test]
async fn association_events_unsubscribed_after_a_write_shutdown_are_not_passed_on() {
    let (client, _peer) = pair().await;
    let events = [Event::Association];
    client.options().subscribe_events(&events).unwrap();
    // Hold the shutdown back: the peer has to answer it before it completes.
    client.shutdown(Shutdown::Write).unwrap();
    client.options().unsubscribe_events(&events).unwrap();
    // Either the notification was already queued when the events were unsubscribed, or
    // `recv` reads it without passing it on: in both cases the end follows.
    let mut received = recv(&client).await;
    if matches!(received, Ok(Some(NotificationOrData::Notification(_)))) {
        received = recv(&client).await;
    }
    assert!(is_end(&received), "{received:?}");
}

/// This side shut the socket down for reading alone: `recv` returns `None` at once and at
/// each call, the association lives, and a send still reaches the peer.
#[tokio::test]
async fn a_read_shutdown_ends_receive_and_leaves_send() {
    let (client, peer) = pair().await;
    client.shutdown(Shutdown::Read).unwrap();
    for _ in 0..3 {
        assert!(is_end(&recv(&client).await));
    }
    client
        .send(b"still here", SendOptions::new())
        .await
        .unwrap();
    let received = recv(&peer).await;
    assert!(
        matches!(&received, Ok(Some(NotificationOrData::Data(message))) if message.payload == b"still here"),
        "{received:?}"
    );
}

/// The peer shuts the association down and reads nothing. A send at a full buffer fails at
/// once, whether it began to wait before that or begins after it. Nobody receives.
#[tokio::test]
async fn a_shutdown_by_the_peer_ends_a_send_at_a_full_buffer() {
    for waits in [true, false] {
        for kind in 0..3 {
            let (client, peer) = pair_with_buffers(Some(8192)).await;
            fill(&client).await;
            let mut send = std::pin::pin!(send_by(kind, &client));
            let mut begun = false;
            if waits {
                let first = tokio::time::timeout(Duration::from_millis(50), send.as_mut()).await;
                assert!(first.is_err(), "{first:?}");
                begun = true;
            }
            peer.shutdown(Shutdown::Write).unwrap();
            if !begun {
                let received = async {
                    while client.status().unwrap().state != ConnState::ShutdownReceived {
                        tokio::time::sleep(Duration::from_millis(1)).await;
                    }
                };
                tokio::time::timeout(WAIT, received).await.unwrap();
            }
            let sent = tokio::time::timeout(WAIT, send).await;
            let sent = sent.unwrap_or_else(|_| panic!("send {kind}, waits {waits}: no end"));
            assert_eq!(
                sent.unwrap_err().kind(),
                std::io::ErrorKind::BrokenPipe,
                "send {kind}, waits {waits}"
            );
        }
    }
}

/// This side shut the socket down for reading alone. A send at a full buffer waits for room,
/// and the peer receives it.
#[tokio::test]
async fn a_read_shutdown_leaves_a_send_at_a_full_buffer() {
    for kind in 0..3 {
        let (client, peer) = pair_with_buffers(Some(8192)).await;
        client.shutdown(Shutdown::Read).unwrap();
        fill(&client).await;
        let mut send = std::pin::pin!(send_by(kind, &client));
        let first = tokio::time::timeout(Duration::from_millis(50), send.as_mut()).await;
        assert!(first.is_err(), "{first:?}");
        let received = async {
            loop {
                match peer.recv().await.unwrap().unwrap() {
                    NotificationOrData::Data(message) if message.payload == b"late" => break,
                    _ => {}
                }
            }
        };
        let both = async { tokio::join!(send, received) };
        let (sent, ()) = tokio::time::timeout(WAIT, both).await.unwrap();
        sent.unwrap();
    }
}

/// This side shut both directions down: `None` for `recv`, a broken pipe for `send`, and
/// the end for the peer.
#[tokio::test]
async fn a_shutdown_of_both_directions_ends_both() {
    let (client, peer) = pair().await;
    client.shutdown(Shutdown::Both).unwrap();
    for _ in 0..3 {
        assert!(is_end(&recv(&client).await));
    }
    assert_eq!(
        send(&client).await.unwrap_err().kind(),
        std::io::ErrorKind::BrokenPipe
    );
    assert!(is_end(&recv(&peer).await));
}

/// What the peer sent before it aborted is received, in each way, and the error after it.
#[tokio::test]
async fn the_messages_before_an_abort_are_received_before_its_error() {
    for kind in 0..3 {
        let (client, peer) = pair().await;
        peer.options().set_nodelay(true).unwrap();
        let messages: Vec<Vec<u8>> = (0..20_u8).map(|index| vec![index; 10]).collect();
        for message in &messages {
            peer.send(message, SendOptions::new()).await.unwrap();
        }
        arrived(&peer).await;
        abort(peer);
        let received = recv_all(kind, &client).await;
        assert_eq!(received, (messages, Some(libc::ECONNRESET)), "{kind}");
        // And at each later call, in each way
        for kind in 0..3 {
            let received = recv_all(kind, &client).await;
            assert_eq!(received, (Vec::new(), Some(libc::ECONNRESET)));
        }
    }
}

/// The peer aborts while several tasks send. Linux tells one call alone of the abort, and each
/// of the others that the association is gone: every task learns of the abort all the same,
/// and none of a shutdown.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_abort_is_an_abort_for_every_task_that_sends() {
    for round in 0..300 {
        let (client, peer) = pair().await;
        let client = Arc::new(client);
        // One task polls: a poll keeps the waker of the last one alone
        let senders: Vec<_> = [0, 1, 2, 0, 1, 0]
            .into_iter()
            .map(|kind| {
                let client = client.clone();
                tokio::spawn(async move {
                    loop {
                        if let Err(error) = send_by(kind, &client).await {
                            return error.raw_os_error();
                        }
                        // With and without a full send buffer at the abort
                        if round % 2 == 0 {
                            tokio::time::sleep(Duration::from_micros(50)).await;
                        } else {
                            tokio::task::yield_now().await;
                        }
                    }
                })
            })
            .collect();
        tokio::time::sleep(Duration::from_millis(2)).await;
        abort(peer);
        for sender in senders {
            let sent = tokio::time::timeout(WAIT, sender).await;
            let error = sent.expect("a send waits after the abort").unwrap();
            assert_eq!(error, Some(libc::ECONNRESET), "round {round}");
        }
        let received = client.recv().await.map(|received| received.is_some());
        let error = received.expect_err("the association was aborted");
        assert_eq!(
            error.raw_os_error(),
            Some(libc::ECONNRESET),
            "round {round}"
        );
    }
}

/// The peer aborts while a send waits for room and no task receives: the send ends.
#[tokio::test]
async fn an_abort_ends_a_send_that_waits_for_room() {
    for kind in 0..3 {
        let (client, peer) = pair_with_buffers(Some(8192)).await;
        fill(&client).await;
        let client = Arc::new(client);
        let sender = tokio::spawn({
            let client = client.clone();
            async move { send_by(kind, &client).await }
        });
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!sender.is_finished());
        abort(peer);
        let sent = tokio::time::timeout(WAIT, sender).await;
        let error = sent.unwrap_or_else(|_| panic!("send {kind} still waits"));
        assert_eq!(
            error.unwrap().unwrap_err().raw_os_error(),
            Some(libc::ECONNRESET)
        );
        let (_, end) = recv_all(kind, &client).await;
        assert_eq!(end, Some(libc::ECONNRESET));
    }
}

/// The association ends before it is accepted. Linux tells the listener of an abort, and the
/// accepted socket nothing: a send says how the association ended all the same, and the
/// messages that had come are received after it.
#[tokio::test]
async fn an_association_that_ended_before_it_was_accepted_says_how() {
    for (aborted, kind) in [true, false]
        .into_iter()
        .flat_map(|aborted| (0..3).map(move |kind| (aborted, kind)))
    {
        let socket = Socket::new_v4(SocketToAssociation::OneToOne).unwrap();
        socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let listener = socket.listen(1).unwrap();
        let client = Socket::new_v4(SocketToAssociation::OneToOne).unwrap();
        client.options().set_nodelay(true).unwrap();
        let client = client
            .connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        for payload in [b"one", b"two"] {
            client.send(payload, SendOptions::new()).await.unwrap();
        }
        arrived(&client).await;
        if aborted {
            abort(client);
        } else {
            client.close(Duration::from_secs(5)).await.unwrap();
        }
        let (accepted, _) = listener.accept().await.unwrap();
        let end = aborted.then_some(libc::ECONNRESET);
        for later in 0..3 {
            let sent = tokio::time::timeout(WAIT, send_by((kind + later) % 3, &accepted)).await;
            let error = sent.expect("a send waits").unwrap_err();
            assert_eq!(error.raw_os_error(), Some(end.unwrap_or(libc::EPIPE)));
        }
        let (payloads, ended) = recv_all(kind, &accepted).await;
        assert_eq!(payloads, [b"one", b"two"]);
        assert_eq!(ended, end);
    }
}

/// This side shuts down while the send buffer is full and the peer reads nothing: the sends
/// that wait end, and later sends do not wait. The other tasks of the thread go on.
#[test]
fn a_shutdown_with_a_full_send_buffer_ends_every_send() {
    for how in [Shutdown::Write, Shutdown::Both] {
        on_one_thread(move || async move {
            let (client, _peer) = pair_with_buffers(Some(8192)).await;
            fill(&client).await;
            let client = Arc::new(client);
            let waiting: Vec<_> = (0..3)
                .map(|kind| {
                    let client = client.clone();
                    tokio::spawn(async move { send_by(kind, &client).await })
                })
                .collect();
            tokio::time::sleep(Duration::from_millis(50)).await;
            client.shutdown(how).unwrap();
            for (kind, task) in waiting.into_iter().enumerate() {
                let sent = tokio::time::timeout(WAIT, task).await;
                let error = sent
                    .unwrap_or_else(|_| panic!("send {kind} still waits after {how:?}"))
                    .unwrap()
                    .unwrap_err();
                assert_eq!(error.kind(), std::io::ErrorKind::BrokenPipe, "{how:?}");
            }
            for kind in 0..3 {
                let sent = tokio::time::timeout(WAIT, send_by(kind, &client)).await;
                let error = sent
                    .unwrap_or_else(|_| panic!("send {kind} waits after {how:?}"))
                    .unwrap_err();
                assert_eq!(error.kind(), std::io::ErrorKind::BrokenPipe, "{how:?}");
            }
        });
    }
}

#[tokio::test]
async fn every_waiting_receiver_learns_of_the_end() {
    // After a shutdown of this side, and after an abort by the peer.
    for aborted in [false, true] {
        let (client, peer) = pair().await;
        let client = Arc::new(client);
        let waiting: Vec<_> = (0..3)
            .map(|_| {
                let client = client.clone();
                tokio::spawn(async move { recv(&client).await })
            })
            .collect();
        // Let the three tasks wait before the association ends.
        tokio::time::sleep(Duration::from_millis(50)).await;
        if aborted {
            abort(peer);
        } else {
            client.shutdown(Shutdown::Write).unwrap();
        }
        for task in waiting {
            let received = task.await.unwrap();
            if aborted {
                assert_eq!(error_number(received), Some(libc::ECONNRESET));
            } else {
                assert!(is_end(&received), "{received:?}");
            }
        }
    }
}

/// The peer accepts, sends a message and ends the association before the task that connects
/// runs again: `connect` succeeds, and `recv` returns the message and then the end.
#[tokio::test]
async fn an_association_that_ended_before_connect_returned_has_its_messages() {
    for aborted in [false, true] {
        let socket = Socket::new_v4(SocketToAssociation::OneToOne).unwrap();
        socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let listener = socket.listen(1).unwrap();
        let client = Socket::new_v4(SocketToAssociation::OneToOne).unwrap();
        let mut connect = std::pin::pin!(client.connect(listener.local_addr().unwrap()));
        std::future::poll_fn(|cx| {
            assert!(connect.as_mut().poll(cx).is_pending());
            std::task::Poll::Ready(())
        })
        .await;
        let (peer, _) = listener.accept().await.unwrap();
        peer.send(b"bye", SendOptions::new()).await.unwrap();
        arrived(&peer).await;
        if aborted {
            abort(peer);
        } else {
            peer.close(WAIT).await.unwrap();
        }
        let client = connect.await.unwrap();
        let end = aborted.then_some(libc::ECONNRESET);
        let received = recv_all(0, &client).await;
        assert_eq!(received, (vec![b"bye".to_vec()], end));
        let error = send(&client).await.unwrap_err();
        assert_eq!(error.raw_os_error(), Some(end.unwrap_or(libc::EPIPE)));
    }
}

/// A descriptor whose association ended before the import, without a subscription to tell it:
/// `recv` and `send` return the end all the same, each time.
#[tokio::test]
async fn an_imported_socket_whose_association_has_ended_says_so() {
    for (aborted, send_first) in [(false, false), (false, true), (true, false), (true, true)] {
        let (client, peer) = pair().await;
        // As a socket that the crate did not make: the kernel has the subscription of the
        // association while it has one, and that of the socket after it
        let unsubscribe = || {
            // `struct sctp_event`: the association, the event and whether it is on
            let mut off = [0_u8; 8];
            off[4..6].copy_from_slice(&(Event::Association as u16).to_ne_bytes());
            // Safety: `off` outlives the call, which only reads it.
            let result = unsafe {
                libc::setsockopt(
                    client.as_raw_fd(),
                    libc::IPPROTO_SCTP,
                    127,
                    off.as_ptr().cast(),
                    off.len() as libc::socklen_t,
                )
            };
            assert_eq!(result, 0, "{}", std::io::Error::last_os_error());
        };
        unsubscribe();
        if aborted {
            abort(peer);
        } else {
            client.shutdown(Shutdown::Write).unwrap();
            assert!(is_end(&recv(&peer).await));
        }
        while client.status().is_ok() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        unsubscribe();
        let descriptor = client.as_fd().try_clone_to_owned().unwrap();
        drop(client);
        let imported = ConnectedSocket::try_from(descriptor).unwrap();
        let end = aborted.then_some(libc::ECONNRESET);
        let end_of_send = Some(end.unwrap_or(libc::EPIPE));
        if send_first {
            let error = send(&imported).await.unwrap_err();
            assert_eq!(error.raw_os_error(), end_of_send);
        }
        for kind in 0..3 {
            assert_eq!(recv_all(kind, &imported).await, (Vec::new(), end));
        }
        let error = send(&imported).await.unwrap_err();
        assert_eq!(error.raw_os_error(), end_of_send);
    }
}

/// `recv` has returned the end of a peer that shut down. An abort of that peer, which has not
/// received everything, does not change what the calls return.
#[tokio::test]
async fn an_abort_after_the_end_does_not_change_it() {
    let (client, peer) = pair_with_buffers(Some(8192)).await;
    fill(&client).await;
    peer.shutdown(Shutdown::Write).unwrap();
    assert_eq!(recv_all(0, &client).await, (Vec::new(), None));
    assert!(client.status().is_ok(), "the peer has everything");
    abort(peer);
    while client.status().is_ok() {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    for kind in 0..3 {
        assert_eq!(recv_all(kind, &client).await, (Vec::new(), None));
        let error = send_by(kind, &client).await.unwrap_err();
        assert_eq!(error.raw_os_error(), Some(libc::EPIPE));
    }
}

/// A connection that the peer refuses is the error of `connect`, which has consumed the
/// socket: nothing is left to call.
#[tokio::test]
async fn a_refused_connect_is_its_error() {
    // A port that nothing listens on: bound, then closed.
    let socket = Socket::new_v4(SocketToAssociation::OneToOne).unwrap();
    socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let address = socket.local_addr().unwrap();
    drop(socket);
    let client = Socket::new_v4(SocketToAssociation::OneToOne).unwrap();
    let error = client.connect(address).await.unwrap_err();
    assert_eq!(error.raw_os_error(), Some(libc::ECONNREFUSED), "{error}");
}

/// The loop of the documentation of `Listener`, on an association whose peer closes: it
/// ends, where a loop on `Ok` span once the end was a message without octets.
#[tokio::test]
async fn the_receive_loop_of_the_documentation_ends_when_the_peer_closes() {
    let (client, association) = pair().await;
    client.send(b"hello", SendOptions::new()).await.unwrap();
    drop(client);
    let mut calls = 0;
    let looped = tokio::time::timeout(Duration::from_millis(500), async {
        while let Some(_received) = association.recv().await? {
            calls += 1;
        }
        std::io::Result::Ok(())
    })
    .await;
    assert!(matches!(looped, Ok(Ok(()))), "{looped:?}");
    assert_eq!(calls, 1);
}

/// A path that fails: every packet to the peer is lost, and the association is given up
/// after its retransmission limit. `recv` returns the error at each call.
#[tokio::test]
#[ignore]
async fn a_lost_peer_in_network_namespace_is_a_time_out() {
    if !namespace::is_own() {
        return;
    }
    let socket = Socket::new_v4(SocketToAssociation::OneToOne).unwrap();
    socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let listener = socket.listen(1).unwrap();
    let client = Socket::new_v4(SocketToAssociation::OneToOne).unwrap();
    let options = client.options();
    // Retransmissions after 100 ms, and an association that is lost after two of them.
    let mut rto = RtoInfo::default();
    (rto.initial, rto.max, rto.min) = (100, 100, 100);
    options.set_rto_info(rto).unwrap();
    let mut path = PeerAddressParams::new(0, "0.0.0.0:0".parse().unwrap());
    path.path_max_retrans = 2;
    options.set_peer_address_params(path).unwrap();
    let association = AssociationParams {
        max_retransmissions: 2,
        ..Default::default()
    };
    options.set_association_params(association).unwrap();
    assert_eq!(
        options.association_params(0).unwrap().max_retransmissions,
        2
    );
    let client = client
        .connect(listener.local_addr().unwrap())
        .await
        .unwrap();
    let (_peer, _) = listener.accept().await.unwrap();

    // Nothing goes through the loopback interface any more.
    let down = std::process::Command::new("ip")
        .args(["link", "set", "lo", "down"])
        .status()
        .unwrap();
    assert!(down.success());
    client
        .send(b"into the void", SendOptions::new())
        .await
        .unwrap();
    let lost = tokio::time::timeout(Duration::from_secs(10), client.recv())
        .await
        .expect("the association is given up after its retransmission limit");
    assert_eq!(error_number(lost), Some(libc::ETIMEDOUT));
    for _ in 0..2 {
        assert_eq!(error_number(recv(&client).await), Some(libc::ETIMEDOUT));
    }
    assert_eq!(
        send(&client).await.unwrap_err().raw_os_error(),
        Some(libc::ETIMEDOUT)
    );
}

#[test]
fn a_lost_peer_is_a_time_out_on_every_call() {
    namespace::run("a_lost_peer_in_network_namespace_is_a_time_out", "true");
}

/// `close` loses nothing of what was sent, where a drop with an unread message aborts
/// and loses it: the arrangement of the review, forty messages and one that was not read.
#[tokio::test]
async fn close_delivers_what_a_drop_with_an_unread_message_loses() {
    async fn received_by_the_peer(close: bool) -> (usize, Received) {
        let (server, peer) = pair().await;
        peer.send(
            b"a request that the server does not read",
            SendOptions::new(),
        )
        .await
        .unwrap();
        for _ in 0..40 {
            server
                .send(&[0x5a; 1000], SendOptions::new())
                .await
                .unwrap();
        }
        if close {
            let unread = server.close(Duration::from_secs(2));
            // The peer reads to the end, which lets the shutdown complete
            let (unread, received) = tokio::join!(unread, count(&peer));
            assert_eq!(unread.unwrap().len(), 1);
            received
        } else {
            tokio::time::sleep(Duration::from_millis(50)).await;
            drop(server);
            count(&peer).await
        }
    }
    async fn count(peer: &ConnectedSocket) -> (usize, Received) {
        let mut messages = 0;
        loop {
            match recv(peer).await {
                Ok(Some(NotificationOrData::Data(_))) => messages += 1,
                Ok(Some(_)) => {}
                end => return (messages, end),
            }
        }
    }

    let (messages, end) = received_by_the_peer(true).await;
    assert_eq!(messages, 40);
    assert!(is_end(&end), "{end:?}");

    let (messages, end) = received_by_the_peer(false).await;
    assert!(messages < 40, "{messages} of 40 after an abort");
    assert_eq!(error_number(end), Some(libc::ECONNRESET));
}

/// A peer that keeps its socket and reads nothing does not hold `close` back: SCTP answers
/// the shutdown by itself.
#[tokio::test]
async fn close_completes_when_the_peer_reads_nothing() {
    let (server, peer) = pair().await;
    let closed = server.close(Duration::from_secs(2)).await;
    assert!(closed.is_ok(), "{closed:?}");
    drop(peer);
}

/// The peer shuts down first and has not received everything: `close` completes when it has,
/// and not when `recv` has returned `None`.
#[tokio::test]
async fn close_waits_until_the_peer_that_shut_down_first_has_everything() {
    const MESSAGES: usize = 30;
    for aborted in [false, true] {
        let socket = Socket::new_v4(SocketToAssociation::OneToOne).unwrap();
        socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
        socket.options().set_recv_buffer_size(8192).unwrap();
        let listener = socket.listen(1).unwrap();
        let client = Socket::new_v4(SocketToAssociation::OneToOne).unwrap();
        let client = client.connect(listener.local_addr().unwrap()).await;
        let client = client.unwrap();
        let (peer, _) = listener.accept().await.unwrap();
        for _ in 0..MESSAGES {
            client.send(&[7; 1000], SendOptions::new()).await.unwrap();
        }
        peer.shutdown(Shutdown::Write).unwrap();
        assert!(is_end(&recv(&client).await));
        assert_ne!(client.status().unwrap().unacked_data, 0);
        let mut closed = tokio::spawn(client.close(WAIT));
        let early = tokio::time::timeout(Duration::from_millis(100), &mut closed).await;
        assert!(early.is_err(), "closed too early: {early:?}");
        if aborted {
            abort(peer);
            let error = closed.await.unwrap().unwrap_err();
            assert_eq!(error.raw_os_error(), Some(libc::ECONNRESET));
        } else {
            let (received, end) = recv_all(0, &peer).await;
            assert_eq!((received.len(), end), (MESSAGES, None));
            assert_eq!(closed.await.unwrap().unwrap(), []);
        }
    }
}

/// A message that is too long to be received is left out of what `close` returns.
#[tokio::test]
async fn close_goes_on_after_a_message_over_the_limit() {
    let (client, peer) = pair().await;
    client.options().set_nodelay(true).unwrap();
    peer.options().set_max_message_size(10);
    for payload in [&b"one"[..], &[0x5a; 20], b"two"] {
        client.send(payload, SendOptions::new()).await.unwrap();
    }
    arrived(&client).await;
    let unread = peer.close(WAIT).await.unwrap();
    let unread: Vec<Vec<u8>> = unread.into_iter().map(|message| message.payload).collect();
    assert_eq!(unread, [b"one", b"two"]);
}

/// A peer that does not read keeps `close` waiting until its deadline.
#[tokio::test]
async fn close_times_out_when_the_peer_has_no_room() {
    let (client, _peer) = pair_with_buffers(Some(8192)).await;
    fill(&client).await;
    let error = client.close(Duration::from_millis(50)).await.unwrap_err();
    assert_eq!(error.kind(), std::io::ErrorKind::TimedOut);
}

/// A socket peeled off from an endpoint, and its peer.
async fn peeled_pair() -> (ConnectedSocket, ConnectedSocket) {
    let socket = Socket::new_v4(SocketToAssociation::OneToMany).unwrap();
    socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let endpoint = socket.into_endpoint(1).unwrap();
    let peer = Socket::new_v4(SocketToAssociation::OneToOne).unwrap();
    let peer = peer.connect(endpoint.local_addr().unwrap()).await.unwrap();
    peer.send(b"hello", SendOptions::new()).await.unwrap();
    let NotificationOrData::Data(hello) = endpoint.recv().await.unwrap() else {
        panic!("not the message of the peer")
    };
    (endpoint.peeloff(hello.assoc_id).unwrap(), peer)
}

/// A socket peeled off from an endpoint shuts down and closes as any other.
#[tokio::test]
async fn a_peeled_off_socket_shuts_down_and_closes() {
    for close in [false, true] {
        let (peeled, peer) = peeled_pair().await;
        peeled.send(b"bye", SendOptions::new()).await.unwrap();
        if close {
            assert_eq!(peeled.close(WAIT).await.unwrap(), []);
        } else {
            peeled.shutdown(Shutdown::Write).unwrap();
            assert!(is_end(&recv(&peeled).await));
            let error = send(&peeled).await.unwrap_err();
            assert_eq!(error.kind(), std::io::ErrorKind::BrokenPipe);
        }
        assert_eq!(recv_all(0, &peer).await, (vec![b"bye".to_vec()], None));
    }
}

/// Drops each packet for `socket` that begins with an ABORT. A peer whose host stops at once sends
/// none.
fn lose_aborts(socket: &ConnectedSocket) {
    let step = |code, jt, jf, k| libc::sock_filter { code, jt, jf, k };
    let mut program = [
        step(0x30, 0, 0, 0), // load the first octet, the type of the first chunk
        step(0x15, 0, 1, 6), // skip one step if it is not an ABORT
        step(0x06, 0, 0, 0), // drop
        step(0x06, 0, 0, u32::MAX),
    ];
    let filter = libc::sock_fprog {
        len: program.len() as _,
        filter: program.as_mut_ptr(),
    };
    // Safety: `filter` and its program live until the call returns, which copies them.
    let result = unsafe {
        libc::setsockopt(
            socket.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_ATTACH_FILTER,
            (&raw const filter).cast(),
            size_of_val(&filter) as libc::socklen_t,
        )
    };
    assert_eq!(result, 0, "{}", std::io::Error::last_os_error());
}

/// The peer at `from` starts again after `abort`: it connects to `to` from the same port.
async fn start_again(from: std::net::SocketAddr, to: std::net::SocketAddr) -> ConnectedSocket {
    let peer = Socket::new_v4(SocketToAssociation::OneToOne).unwrap();
    peer.bind(from).unwrap();
    peer.connect(to).await.unwrap()
}

/// A peer that starts again while `close` waits has lost what it had not acknowledged: Linux
/// throws it away, and shuts the association down in order.
#[tokio::test]
async fn close_fails_when_the_peer_restarts_meanwhile() {
    for (peeled, driven) in [(false, false), (false, true), (true, false), (true, true)] {
        let case = format!("peeled off {peeled}, driven {driven}");
        let (socket, peer) = if peeled {
            peeled_pair().await
        } else {
            pair().await
        };
        let (here, there) = (socket.local_addr().unwrap(), peer.local_addr().unwrap());
        lose_aborts(&socket);
        abort(peer);
        for _ in 0..20 {
            socket.send(b"lost", SendOptions::new()).await.unwrap();
        }
        let mut closed: std::pin::Pin<Box<dyn Future<Output = std::io::Result<()>>>> = if driven {
            let (writer, _) = driver::spawn(socket, driver::DriverConfig::default()).unwrap();
            Box::pin(writer.close(WAIT))
        } else {
            Box::pin(async { socket.close(WAIT).await.map(|_| ()) })
        };
        let waits = std::future::poll_fn(|cx| Poll::Ready(closed.as_mut().poll(cx).is_pending()));
        assert!(waits.await, "{case}");
        let _peer = start_again(there, here).await;
        let error = closed.await.expect_err(&case);
        assert_eq!(error.kind(), std::io::ErrorKind::ConnectionReset, "{case}");
    }
}

/// A peer that started again before `close` is no error of it: the messages since then arrive,
/// and so do those that the peer sent.
#[tokio::test]
async fn close_delivers_after_a_restart_of_the_peer() {
    let (socket, peer) = pair().await;
    let (here, there) = (socket.local_addr().unwrap(), peer.local_addr().unwrap());
    lose_aborts(&socket);
    abort(peer);
    let peer = start_again(there, here).await;
    peer.send(b"again", SendOptions::new()).await.unwrap();
    socket.send(b"bye", SendOptions::new()).await.unwrap();
    arrived(&peer).await;
    let unread = socket.close(WAIT).await.unwrap();
    assert_eq!(unread.len(), 1);
    assert_eq!(unread[0].payload, b"again");
    assert_eq!(recv_all(0, &peer).await, (vec![b"bye".to_vec()], None));
}

/// `close` of an association that the peer aborted is the error of the abort, which `recv`
/// gives; `abort` of a socket peeled off an endpoint, whose association the peer aborted, is
/// the broken pipe of the kernel.
#[tokio::test]
async fn closing_or_aborting_an_association_that_the_peer_aborted() {
    let (client, peer) = pair().await;
    client.abort(b"").unwrap();
    assert_eq!(error_number(recv(&peer).await), Some(libc::ECONNRESET));
    let error = tokio::time::timeout(Duration::from_secs(2), peer.close(Duration::from_secs(1)))
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(error.raw_os_error(), Some(libc::ECONNRESET), "{error}");

    let (peeled, client) = peeled_pair().await;
    client.abort(b"").unwrap();
    assert_eq!(error_number(recv(&peeled).await), Some(libc::ECONNRESET));
    let error = peeled.abort(b"too late").unwrap_err();
    assert_eq!(error.raw_os_error(), Some(libc::EPIPE), "{error}");
}

/// After the end that a send learned of, `recv` still reports a message over the limit that
/// the peer had sent, then the end.
#[tokio::test]
async fn after_the_end_a_message_over_the_limit_is_reported() {
    for aborted in [false, true] {
        let (client, peer) = pair().await;
        peer.options().set_max_message_size(10);
        client.send(&[0x5a; 20], SendOptions::new()).await.unwrap();
        arrived(&client).await;
        if aborted {
            abort(client);
        } else {
            drop(client);
        }
        // The shutdown completes, whatever the peer has not read
        while peer.status().is_ok() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        let end = aborted.then_some(libc::ECONNRESET);
        let error = send(&peer).await.unwrap_err();
        assert_eq!(error.raw_os_error(), Some(end.unwrap_or(libc::EPIPE)));
        let error = recv(&peer).await.unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::InvalidData, "{error}");
        assert_eq!(recv_all(0, &peer).await, (Vec::new(), end));
    }
}

/// Nothing describes an association that has ended, or that an endpoint does not have.
#[tokio::test]
async fn the_status_and_the_addresses_fail_after_the_end() {
    fn kinds<A, B, C>(
        status: std::io::Result<A>,
        addresses: std::io::Result<B>,
        paths: std::io::Result<C>,
    ) -> [Option<std::io::ErrorKind>; 3] {
        let kind = |error: std::io::Error| error.kind();
        [
            status.err().map(kind),
            addresses.err().map(kind),
            paths.err().map(kind),
        ]
    }
    let invalid = [Some(std::io::ErrorKind::InvalidInput); 3];

    let (client, peer) = pair().await;
    drop(peer);
    assert_eq!(recv_all(0, &client).await, (vec![], None));
    let (status, addresses) = (client.status(), client.peer_addrs());
    assert_eq!(kinds(status, addresses, client.paths()), invalid);

    let socket = Socket::new_v4(SocketToAssociation::OneToMany).unwrap();
    socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let endpoint = socket.into_endpoint(1).unwrap();
    let (status, addresses) = (endpoint.status(1000), endpoint.peer_addrs(1000));
    assert_eq!(kinds(status, addresses, endpoint.paths(1000)), invalid);
    let local = endpoint.local_addrs(1000).unwrap_err();
    assert_eq!(local.kind(), std::io::ErrorKind::InvalidInput);
}
