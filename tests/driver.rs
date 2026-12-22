//! The driver: one task that writes a socket in batches, one that reads it, and the overload
//! of the writer's queue, which its sojourns tell.
//!
//! The tests that carry thousands of messages have two threads, a sender's and a receiver's:
//! a receiver on the sender's thread falls behind by more than its receive buffer holds, and
//! Linux then drops packets, which wait for a retransmission timeout of a second.

use oxirush_sctp::driver::{self, DriverConfig, OnOverload, SendError};
use oxirush_sctp::{
    AssociationId, ConnectedSocket, NotificationOrData, OneToManyEndpoint, SendOptions, Socket,
    SocketToAssociation,
};
use std::time::{Duration, Instant};

const WAIT: Duration = Duration::from_secs(10);

/// What the receivers ask for, as a peer that takes bursts of thousands of small messages
/// needs: Linux counts the memory of each message in the receive buffer, several times its
/// octets, and stops a sender that fills it until a retransmission timeout.
const RECEIVE_BUFFER: usize = 2 << 20;

async fn pair() -> (ConnectedSocket, ConnectedSocket) {
    let socket = Socket::new_v4(SocketToAssociation::OneToOne).unwrap();
    socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    socket
        .options()
        .set_recv_buffer_size(RECEIVE_BUFFER)
        .unwrap();
    let listener = socket.listen(1).unwrap();
    let client = Socket::new_v4(SocketToAssociation::OneToOne).unwrap();
    let client = client
        .connect(listener.local_addrs().unwrap()[0])
        .await
        .unwrap();
    let (server, _) = listener.accept().await.unwrap();
    (client, server)
}

fn numbered(index: u32) -> Vec<u8> {
    let mut payload = vec![0x5a; 200];
    payload[..4].copy_from_slice(&index.to_be_bytes());
    payload
}

fn number(payload: &[u8]) -> u32 {
    u32::from_be_bytes(payload[..4].try_into().unwrap())
}

/// A writer that is never overloaded, also on a busy machine.
fn never_overloaded() -> DriverConfig {
    let mut config = DriverConfig::default();
    config.target = Duration::from_secs(60);
    config.ceiling = Duration::from_secs(60);
    config
}

/// Messages queued by several tasks of one writer arrive whole, each task's in its order.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_writer_keeps_the_order_of_what_it_queues() {
    let (client, server) = pair().await;
    let (writer, _) = driver::spawn(client, never_overloaded()).unwrap();
    let (_, mut reader) = driver::spawn(server, DriverConfig::default()).unwrap();
    for index in 0..10_000 {
        writer
            .send(numbered(index), SendOptions::new().ppid(60))
            .await
            .unwrap();
    }
    for index in 0..10_000 {
        match tokio::time::timeout(WAIT, reader.recv()).await.unwrap() {
            Some(Ok(NotificationOrData::Data(message))) => {
                assert_eq!(number(&message.payload), index);
                assert_eq!(message.ppid, 60);
            }
            other => panic!("{other:?}"),
        }
    }
    // The writer counts a batch once the socket took it, which may be after the peer read it
    let deadline = Instant::now() + WAIT;
    while writer.overload().sent < 10_000 && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    let overload = writer.overload();
    assert_eq!(overload.sent, 10_000);
    assert!(!overload.overloaded);
}

/// The associations of an endpoint take turns: a message for one comes before the backlog of
/// another has gone.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_associations_of_an_endpoint_take_turns() {
    let socket = Socket::new_v4(SocketToAssociation::OneToMany).unwrap();
    socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let endpoint = socket.into_endpoint(4).unwrap();
    let address = endpoint.local_addr().unwrap();
    let mut clients = Vec::new();
    let mut identities = Vec::new();
    for _ in 0..2 {
        let client = Socket::new_v4(SocketToAssociation::OneToOne).unwrap();
        client
            .options()
            .set_recv_buffer_size(RECEIVE_BUFFER)
            .unwrap();
        let client = client.connect(address).await.unwrap();
        client.send(b"hello", SendOptions::new()).await.unwrap();
        let identity = loop {
            if let NotificationOrData::Data(message) = endpoint.recv().await.unwrap() {
                break message.assoc_id;
            }
        };
        clients.push(client);
        identities.push(identity);
    }
    let (writer, _) = driver::spawn(endpoint, never_overloaded()).unwrap();
    let options = SendOptions::new();
    for index in 0..5000 {
        let message = numbered(index);
        writer.send(identities[0], message, options).await.unwrap();
    }
    let other = b"the other".to_vec();
    writer.send(identities[1], other, options).await.unwrap();
    let quiet = clients.pop().unwrap();
    let busy = clients.pop().unwrap();
    let started = Instant::now();
    let busy_reader = tokio::spawn(async move {
        let mut times = Vec::new();
        for _ in 0..5000 {
            busy.recv().await.unwrap().unwrap();
            times.push(Instant::now());
        }
        times
    });
    let other = tokio::time::timeout(WAIT, quiet.recv())
        .await
        .unwrap()
        .unwrap();
    let other_at = Instant::now();
    assert!(
        matches!(other, Some(NotificationOrData::Data(message)) if message.payload == b"the other")
    );
    let times = busy_reader.await.unwrap();
    // The endpoint's own socket has Nagle's algorithm on: the driver turns it off, or each
    // batch would wait for the acknowledgement that the peer delays, and this would take 11 s.
    assert!(
        started.elapsed() < Duration::from_secs(3),
        "{:?} for 5000 messages",
        started.elapsed()
    );
    let before = times.iter().filter(|at| **at < other_at).count();
    assert!(
        before < 2500,
        "{before} of 5000 came before the other association's"
    );
}

/// A burst that the socket drains is no overload: the shortest sojourn of its interval is
/// that of its first messages.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_burst_that_drains_is_no_overload() {
    let (client, server) = pair().await;
    let (writer, _) = driver::spawn(client, DriverConfig::default()).unwrap();
    let (_, mut reader) = driver::spawn(server, DriverConfig::default()).unwrap();
    for index in 0..3000 {
        writer
            .try_send(numbered(index), SendOptions::new())
            .unwrap();
    }
    for _ in 0..3000 {
        tokio::time::timeout(WAIT, reader.recv())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }
    tokio::time::sleep(Duration::from_millis(150)).await;
    let overload = writer.overload();
    assert!(!overload.overloaded, "{overload:?}");
    assert_eq!(overload.refused, 0);
}

/// A queue that stands, here because the peer reads nothing, is in overload once the
/// shortest sojourn of an interval is above the target: a send fails at once, and is
/// counted. Once the peer reads, the overload ends.
#[tokio::test]
async fn a_standing_queue_is_in_overload_until_it_drains() {
    let (client, server) = pair().await;
    let mut config = DriverConfig::default();
    config.target = Duration::from_millis(2);
    config.interval = Duration::from_millis(20);
    let (writer, _) = driver::spawn(client, config).unwrap();
    // Large, for the peer's receive buffer to fill soon
    let payload = vec![0x5a; 10_000];
    let started = Instant::now();
    let refused = loop {
        match writer.try_send(payload.clone(), SendOptions::new()) {
            Ok(()) => {}
            Err(SendError::Overloaded) => break started.elapsed(),
            Err(other) => panic!("{other}"),
        }
        if started.elapsed() > WAIT {
            panic!("no overload: {:?}", writer.overload());
        }
        tokio::time::sleep(Duration::from_micros(200)).await;
    };
    let overload = writer.overload();
    assert!(overload.overloaded && overload.refused == 1, "{overload:?}");
    assert!(overload.min > config.target, "{overload:?}");
    assert!(overload.queued > 0);
    eprintln!("overload after {refused:?}: {overload:?}");
    // With `Wait`, a send waits for the end of the overload: the peer reads, the queue
    // drains, and it goes.
    let (_, mut reader) = driver::spawn(server, DriverConfig::default()).unwrap();
    let draining = tokio::spawn(async move {
        while let Some(received) = reader.recv().await {
            received.unwrap();
        }
    });
    let deadline = Instant::now() + WAIT;
    while writer.overload().overloaded {
        assert!(
            Instant::now() < deadline,
            "the overload did not end: {:?}",
            writer.overload()
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    writer
        .send(payload.clone(), SendOptions::new())
        .await
        .unwrap();
    draining.abort();
}

/// With `OnOverload::Wait`, a send in overload waits for its end instead of failing.
#[tokio::test]
async fn a_send_can_wait_for_the_end_of_the_overload() {
    let (client, server) = pair().await;
    let mut config = DriverConfig::default();
    config.target = Duration::from_millis(2);
    config.interval = Duration::from_millis(20);
    config.on_overload = OnOverload::Wait;
    let (writer, _) = driver::spawn(client, config).unwrap();
    let payload = vec![0x5a; 10_000];
    let deadline = Instant::now() + WAIT;
    while !writer.overload().overloaded {
        assert!(
            Instant::now() < deadline,
            "no overload: {:?}",
            writer.overload()
        );
        let _ = writer.try_send(payload.clone(), SendOptions::new());
        tokio::time::sleep(Duration::from_micros(200)).await;
    }
    let waiting = tokio::spawn({
        let writer = writer.clone();
        let payload = payload.clone();
        async move { writer.send(payload, SendOptions::new()).await }
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(!waiting.is_finished(), "the send did not wait");
    let (_, mut reader) = driver::spawn(server, DriverConfig::default()).unwrap();
    tokio::spawn(async move { while reader.recv().await.is_some() {} });
    tokio::time::timeout(WAIT, waiting)
        .await
        .expect("the send waited past the overload")
        .unwrap()
        .unwrap();
    assert_eq!(writer.overload().refused, 0);
}

/// The queue holds its octets at most: `try_send` is refused past them, and `send` waits.
#[tokio::test]
async fn the_queue_has_a_limit_in_octets() {
    let (client, _server) = pair().await;
    let mut config = DriverConfig::default();
    config.max_queued = 10_000;
    // No overload in this test: only the limit.
    config.target = Duration::from_secs(3600);
    config.ceiling = Duration::from_secs(3600);
    let (writer, _) = driver::spawn(client, config).unwrap();
    let payload = vec![0x5a; 1000];
    let deadline = Instant::now() + WAIT;
    loop {
        match writer.try_send(payload.clone(), SendOptions::new()) {
            Ok(()) => {}
            Err(SendError::Full) => break,
            Err(other) => panic!("{other}"),
        }
        assert!(
            Instant::now() < deadline,
            "never full: {:?}",
            writer.overload()
        );
        tokio::task::yield_now().await;
    }
    assert!(writer.overload().queued_octets <= 10_000);
    let waiting = writer.send(payload, SendOptions::new());
    assert!(
        tokio::time::timeout(Duration::from_millis(100), waiting)
            .await
            .is_err(),
        "a send did not wait for room"
    );
}

/// The end that the reader has returned stops the writer too: the next `send` fails, and no
/// message is accepted that nobody gets.
#[tokio::test]
async fn the_end_of_the_association_ends_the_reader_and_the_writer() {
    for (aborted, end) in [
        (false, std::io::ErrorKind::BrokenPipe),
        (true, std::io::ErrorKind::ConnectionReset),
    ] {
        let (client, server) = pair().await;
        let (writer, mut reader) = driver::spawn(server, DriverConfig::default()).unwrap();
        if aborted {
            client.abort(b"").unwrap();
        } else {
            client.close(WAIT).await.unwrap();
        }
        while let Some(received) = tokio::time::timeout(WAIT, reader.recv()).await.unwrap() {
            assert_eq!(error_kind(received), Some(end));
        }
        for error in [
            writer.send(b"late".to_vec(), SendOptions::new()).await,
            writer.try_send(b"late".to_vec(), SendOptions::new()),
        ] {
            assert_eq!(error_kind(error.map_err(std::io::Error::from)), Some(end));
        }
        assert_eq!(writer.overload().failed, 0);
    }
}

/// A batch of 0 messages would send nothing.
#[tokio::test]
#[should_panic(expected = "invalid batch: expected at least 1, found 0")]
async fn a_batch_of_0_messages_is_refused() {
    let (client, _server) = pair().await;
    let mut config = DriverConfig::default();
    config.batch = 0;
    let _ = driver::spawn(client, config);
}

/// Linux takes 1024 messages a call at most: a larger batch is one of that size.
#[tokio::test]
async fn a_batch_can_be_of_any_size() {
    let (client, server) = pair().await;
    let mut config = never_overloaded();
    config.batch = usize::MAX;
    let (writer, _) = driver::spawn(client, config).unwrap();
    let (_, mut reader) = driver::spawn(server, config).unwrap();
    writer.send(vec![1], SendOptions::new()).await.unwrap();
    assert_eq!(next_payload(&mut reader).await, [1]);
}

/// A writer whose task went with its runtime accepts nothing more, and counts what was queued as
/// failed, also what the task had taken from the queue.
#[test]
fn the_end_of_the_runtime_closes_the_writer() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let (writer, _peer) = runtime.block_on(async {
        let (client, peer) = pair_with_small_buffers().await;
        let (writer, _) = driver::spawn(client, never_overloaded()).unwrap();
        for index in 0..100 {
            let sent = writer.send(numbered(index).repeat(5), SendOptions::new());
            sent.await.unwrap();
        }
        (writer, peer)
    });
    drop(runtime);
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        let sent = tokio::time::timeout(WAIT, writer.send(vec![1], SendOptions::new())).await;
        let sent = sent.expect("a send to a task that is gone waits");
        assert!(matches!(sent, Err(SendError::Closed(_))), "{sent:?}");
        let state = writer.overload();
        assert_eq!((state.queued, state.queued_octets), (0, 0), "{state:?}");
        assert_eq!(state.sent + state.failed, 100, "{state:?}");
        assert!(state.failed > 0, "{state:?}");
        let error = writer.close(WAIT).await.unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::BrokenPipe);
    });
}

/// The driver needs the timers of the runtime: `spawn` says so, not a task that nobody sees.
#[test]
#[should_panic(expected = "timers are disabled")]
fn a_driver_does_not_start_without_timers() {
    let mut runtime = tokio::runtime::Builder::new_current_thread();
    runtime.enable_io().build().unwrap().block_on(async {
        let (client, _server) = pair().await;
        let _ = driver::spawn(client, DriverConfig::default());
    });
}

/// What the peer sent before it aborted passes through the reader, and the error after it.
#[tokio::test]
async fn the_reader_passes_on_the_messages_before_an_abort() {
    let (client, server) = pair().await;
    for index in 0..20 {
        let sent = client.send(&numbered(index), SendOptions::new()).await;
        sent.unwrap();
    }
    while client.status().unwrap().unacked_data != 0 {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    client.abort(b"").unwrap();
    let (_writer, mut reader) = driver::spawn(server, DriverConfig::default()).unwrap();
    for index in 0..20 {
        assert_eq!(number(&next_payload(&mut reader).await), index);
    }
    let ended = tokio::time::timeout(WAIT, reader.recv()).await.unwrap();
    let error = ended.expect("the error of the abort").unwrap_err();
    assert_eq!(error.kind(), std::io::ErrorKind::ConnectionReset);
    let ended = tokio::time::timeout(WAIT, reader.recv()).await.unwrap();
    assert!(ended.is_none());
}

/// An endpoint, and a peer that has an association with it, whose ID at the endpoint the
/// first message gives.
async fn endpoint_and_peer() -> (OneToManyEndpoint, ConnectedSocket, AssociationId) {
    let socket = Socket::new_v4(SocketToAssociation::OneToMany).unwrap();
    socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let endpoint = socket.into_endpoint(4).unwrap();
    let peer = Socket::new_v4(SocketToAssociation::OneToOne).unwrap();
    let peer = peer.connect(endpoint.local_addr().unwrap()).await.unwrap();
    peer.send(b"hello", SendOptions::new()).await.unwrap();
    let NotificationOrData::Data(message) = endpoint.recv().await.unwrap() else {
        panic!("not the message of the peer")
    };
    (endpoint, peer, message.assoc_id)
}

/// The data of the next item of `reader`.
async fn next_payload(reader: &mut driver::Reader) -> Vec<u8> {
    match tokio::time::timeout(WAIT, reader.recv()).await.unwrap() {
        Some(Ok(NotificationOrData::Data(message))) => message.payload,
        other => panic!("{other:?}"),
    }
}

/// Until the counters of `writer` say that `sent` messages were sent and `failed` failed.
async fn settled<S>(writer: &driver::Writer<S>, sent: u64, failed: u64) -> driver::Overload {
    let deadline = Instant::now() + WAIT;
    loop {
        let overload = writer.overload();
        if (overload.sent, overload.failed) == (sent, failed) {
            return overload;
        }
        assert!(Instant::now() < deadline, "{overload:?}");
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}

/// The reader of an endpoint's driver passes on what its associations send.
#[tokio::test]
async fn the_reader_of_an_endpoint_passes_on_its_messages() {
    let (endpoint, peer, _) = endpoint_and_peer().await;
    let (_writer, mut reader) = driver::spawn(endpoint, DriverConfig::default()).unwrap();
    peer.send(b"again", SendOptions::new()).await.unwrap();
    assert_eq!(next_payload(&mut reader).await, b"again");
}

/// The reader passes on several items a call, appended, in their order, and says how many.
#[tokio::test]
async fn the_reader_passes_on_several_items_a_call() {
    let (client, server) = pair().await;
    let (_writer, mut reader) = driver::spawn(server, DriverConfig::default()).unwrap();
    for index in 0..3 {
        client
            .send(&numbered(index), SendOptions::new())
            .await
            .unwrap();
    }
    let mut received = Vec::new();
    while received.len() < 3 {
        let before = received.len();
        let count = tokio::time::timeout(WAIT, reader.recv_many(&mut received, 64))
            .await
            .unwrap();
        assert!(count > 0, "the reader ended");
        assert_eq!(count, received.len() - before);
    }
    let numbers: Vec<u32> = received
        .into_iter()
        .map(|item| match item {
            Ok(NotificationOrData::Data(message)) => number(&message.payload),
            other => panic!("{other:?}"),
        })
        .collect();
    assert_eq!(numbers, [0, 1, 2]);
}

/// Once the last clone of its writer and its reader are dropped, the tasks of a driver end
/// and let the socket go: the peer sees the end of the association.
#[tokio::test]
async fn dropping_the_writer_and_the_reader_lets_the_socket_go() {
    let (client, server) = pair().await;
    let (writer, reader) = driver::spawn(client, DriverConfig::default()).unwrap();
    writer
        .send(b"last".to_vec(), SendOptions::new())
        .await
        .unwrap();
    match tokio::time::timeout(WAIT, server.recv()).await.unwrap() {
        Ok(Some(NotificationOrData::Data(message))) => assert_eq!(message.payload, b"last"),
        other => panic!("{other:?}"),
    }
    let clone = writer.clone();
    drop(clone);
    // The writer's task wakes, finds a writer left, and waits again
    tokio::time::sleep(Duration::from_millis(20)).await;
    drop(writer);
    drop(reader);
    let end = tokio::time::timeout(WAIT, server.recv())
        .await
        .expect("the socket of the driver is closed");
    assert!(end.unwrap().is_none());
}

/// A message over the limit is reported and the reader goes on; an error that lasts, that of
/// an association that the peer aborted, is reported once, and the reader ends.
#[tokio::test]
async fn the_reader_goes_on_after_a_message_over_the_limit_and_ends_after_an_abort() {
    let (client, server) = pair().await;
    server.options().set_max_message_size(10);
    let (_writer, mut reader) = driver::spawn(server, DriverConfig::default()).unwrap();
    client.send(&[0x5a; 20], SendOptions::new()).await.unwrap();
    client.send(b"next", SendOptions::new()).await.unwrap();
    // The error of the message comes after the messages of its batch
    let mut seen = Vec::new();
    for _ in 0..2 {
        match tokio::time::timeout(WAIT, reader.recv()).await.unwrap() {
            Some(Err(error)) => seen.push(format!("{:?}", error.kind())),
            Some(Ok(NotificationOrData::Data(message))) => {
                seen.push(String::from_utf8(message.payload).unwrap())
            }
            other => panic!("{other:?}"),
        }
    }
    seen.sort();
    assert_eq!(seen, ["InvalidData", "next"]);
    client.abort(b"").unwrap();
    match tokio::time::timeout(WAIT, reader.recv()).await.unwrap() {
        Some(Err(error)) => assert_eq!(error.raw_os_error(), Some(libc::ECONNRESET)),
        other => panic!("{other:?}"),
    }
    assert!(
        tokio::time::timeout(WAIT, reader.recv())
            .await
            .unwrap()
            .is_none()
    );
}

/// What the writer sent leaves the queue, with its octets.
#[tokio::test]
async fn what_was_sent_leaves_the_queue() {
    let (client, server) = pair().await;
    let (writer, _) = driver::spawn(client, DriverConfig::default()).unwrap();
    for _ in 0..3 {
        writer
            .try_send(b"four".to_vec(), SendOptions::new())
            .unwrap();
    }
    let overload = settled(&writer, 3, 0).await;
    assert_eq!((overload.queued, overload.queued_octets), (0, 0));
    for _ in 0..3 {
        let received = tokio::time::timeout(WAIT, server.recv()).await.unwrap();
        assert!(matches!(received, Ok(Some(NotificationOrData::Data(_)))));
    }
}

/// On an endpoint, the messages to an association that it does not have fail and leave the
/// queue, octets and all, and those of its other associations in the same batch are sent.
#[tokio::test]
async fn the_messages_to_an_association_that_an_endpoint_lacks_fail_alone() {
    let (endpoint, peer, assoc_id) = endpoint_and_peer().await;
    let (writer, _reader) = driver::spawn(endpoint, DriverConfig::default()).unwrap();
    // Queued at once, for one batch: those to the association that is not first
    let options = SendOptions::new();
    for _ in 0..3 {
        let lacking = assoc_id + 100;
        writer.try_send(lacking, b"lost".to_vec(), options).unwrap();
    }
    for _ in 0..2 {
        writer
            .try_send(assoc_id, b"kept".to_vec(), options)
            .unwrap();
    }
    let overload = settled(&writer, 2, 3).await;
    assert_eq!((overload.queued, overload.queued_octets), (0, 0));
    for _ in 0..2 {
        match tokio::time::timeout(WAIT, peer.recv()).await.unwrap() {
            Ok(Some(NotificationOrData::Data(message))) => assert_eq!(message.payload, b"kept"),
            other => panic!("{other:?}"),
        }
    }
}

/// `pair` with buffers that a few messages fill: what the driver queues waits there.
async fn pair_with_small_buffers() -> (ConnectedSocket, ConnectedSocket) {
    pair_with_buffers(Some(8192)).await
}

/// `None` leaves the buffers of Linux, which a few hundred messages fill.
async fn pair_with_buffers(octets: Option<usize>) -> (ConnectedSocket, ConnectedSocket) {
    let socket = Socket::new_v4(SocketToAssociation::OneToOne).unwrap();
    socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let client = Socket::new_v4(SocketToAssociation::OneToOne).unwrap();
    if let Some(octets) = octets {
        socket.options().set_recv_buffer_size(octets).unwrap();
        client.options().set_send_buffer_size(octets).unwrap();
    }
    let listener = socket.listen(1).unwrap();
    let address = listener.local_addr().unwrap();
    let client = client.connect(address).await.unwrap();
    let (server, _) = listener.accept().await.unwrap();
    (client, server)
}

/// The numbers of the messages of `socket` up to its end, `pause` after each.
async fn numbers(socket: &ConnectedSocket, pause: Duration) -> std::io::Result<Vec<u32>> {
    let mut received = Vec::new();
    while let Some(one) = tokio::time::timeout(WAIT, socket.recv()).await.unwrap()? {
        if let NotificationOrData::Data(message) = one {
            received.push(number(&message.payload));
        }
        tokio::time::sleep(pause).await;
    }
    Ok(received)
}

fn error_kind<T>(result: std::io::Result<T>) -> Option<std::io::ErrorKind> {
    result.err().map(|error| error.kind())
}

/// `close` with a full send buffer and a peer that reads slowly: the peer receives what is
/// queued, in its order, then the end. The reader, in another task, receives what the peer
/// had sent, then the end.
#[tokio::test]
async fn closing_the_writer_delivers_what_is_queued() {
    let (client, server) = pair_with_small_buffers().await;
    let (writer, mut reader) = driver::spawn(client, never_overloaded()).unwrap();
    let options = SendOptions::new();
    for index in 0..60 {
        writer.send(numbered(index), options).await.unwrap();
    }
    server.send(b"answer", options).await.unwrap();
    let counters = writer.clone();
    let closing = tokio::spawn(writer.close(WAIT));
    let reading = tokio::spawn(async move {
        assert_eq!(next_payload(&mut reader).await, b"answer");
        reader.recv().await.is_none()
    });
    let received = numbers(&server, Duration::from_millis(1)).await.unwrap();
    assert_eq!(received, (0..60).collect::<Vec<_>>());
    closing.await.unwrap().unwrap();
    let ended = tokio::time::timeout(WAIT, reading).await.unwrap();
    assert!(ended.unwrap(), "the reader goes on after the end");
    let overload = counters.overload();
    assert_eq!((overload.sent, overload.failed), (60, 0));
    // The writer stays closed for its clones, and a second `close` has the same result
    let error = counters.send(numbered(60), options).await.unwrap_err();
    assert_eq!(
        error_kind::<()>(Err(error.into())),
        Some(std::io::ErrorKind::BrokenPipe)
    );
    counters.close(WAIT).await.unwrap();
}

/// The reader was dropped before the peer sent anything. The unread message does not make an
/// abort of the end.
#[tokio::test]
async fn closing_the_writer_without_a_reader_delivers_what_is_queued() {
    let (client, server) = pair_with_small_buffers().await;
    let (writer, reader) = driver::spawn(client, never_overloaded()).unwrap();
    drop(reader);
    let options = SendOptions::new();
    server.send(b"unread", options).await.unwrap();
    for index in 0..60 {
        writer.send(numbered(index), options).await.unwrap();
    }
    let closing = tokio::spawn(writer.close(WAIT));
    let received = numbers(&server, Duration::ZERO).await.unwrap();
    assert_eq!(received, (0..60).collect::<Vec<_>>());
    closing.await.unwrap().unwrap();
}

/// The peer answers each message before it reads the next one, and nobody reads the answers:
/// it stops reading when they fill the buffers. `close` takes them away.
#[tokio::test]
async fn closing_the_writer_without_a_reader_takes_what_the_peer_sends() {
    let (server, client) = pair_with_buffers(None).await;
    let (writer, reader) = driver::spawn(client, never_overloaded()).unwrap();
    drop(reader);
    let options = SendOptions::new();
    let payload = vec![0x5a; 1000];
    for _ in 0..3000 {
        writer.send(payload.clone(), options).await.unwrap();
    }
    let peer = tokio::spawn(async move {
        let mut received = 0;
        while let Ok(Some(_)) = server.recv().await {
            received += 1;
            // It fails once the writer has shut down
            let _ = server.send(&payload, options).await;
        }
        received
    });
    writer.close(WAIT).await.unwrap();
    assert_eq!(peer.await.unwrap(), 3000);
}

/// `close` does not wait for a reader that has more than it can hold: the messages of the
/// peer are there afterwards.
#[tokio::test]
async fn closing_the_writer_does_not_wait_for_the_reader() {
    let (client, server) = pair().await;
    let mut config = never_overloaded();
    config.reader_capacity = 1;
    let (writer, mut reader) = driver::spawn(client, config).unwrap();
    for index in 0..20 {
        let sent = server.send(&numbered(index), SendOptions::new()).await;
        sent.unwrap();
    }
    while server.status().unwrap().unacked_data > 0 {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    writer.close(WAIT).await.unwrap();
    for index in 0..20 {
        assert_eq!(number(&next_payload(&mut reader).await), index);
    }
    assert!(reader.recv().await.is_none());
}

/// The peer aborts while the writer closes: `close` returns that, and the queued messages
/// count as failed.
#[tokio::test]
async fn an_abort_while_the_writer_closes_is_its_error() {
    let (client, server) = pair_with_small_buffers().await;
    let (writer, _reader) = driver::spawn(client, never_overloaded()).unwrap();
    for index in 0..60 {
        writer
            .send(numbered(index), SendOptions::new())
            .await
            .unwrap();
    }
    let counters = writer.clone();
    let closing = tokio::spawn(writer.close(WAIT));
    for _ in 0..3 {
        server.recv().await.unwrap().unwrap();
    }
    server.options().set_linger(Some(Duration::ZERO)).unwrap();
    drop(server);
    let closed = error_kind(closing.await.unwrap());
    assert_eq!(closed, Some(std::io::ErrorKind::ConnectionReset));
    let overload = counters.overload();
    assert_eq!((overload.sent + overload.failed, overload.queued), (60, 0));
    assert!(overload.failed > 0, "{overload:?}");
    let closed = error_kind(counters.close(WAIT).await);
    assert_eq!(closed, Some(std::io::ErrorKind::ConnectionReset));
}

/// A clone goes on sending while another writer closes: the peer receives each message that
/// `send` accepted, and `send` fails after that.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn closing_the_writer_ends_its_clones() {
    // The clone waits for room in the queue, or puts more there than the socket holds
    for room in [2_000, 20_000] {
        let (client, server) = pair_with_small_buffers().await;
        let mut config = never_overloaded();
        config.max_queued = room;
        let (writer, _reader) = driver::spawn(client, config).unwrap();
        let clone = writer.clone();
        let sending = tokio::spawn(async move {
            let mut accepted = 0;
            loop {
                match clone.send(numbered(accepted), SendOptions::new()).await {
                    Ok(()) => accepted += 1,
                    Err(SendError::Closed(error)) => {
                        assert_eq!(error.kind(), std::io::ErrorKind::BrokenPipe);
                        return accepted;
                    }
                    Err(error) => panic!("{error}"),
                }
                tokio::task::yield_now().await;
            }
        });
        let receiving = tokio::spawn(async move { numbers(&server, Duration::ZERO).await });
        tokio::time::sleep(Duration::from_millis(20)).await;
        writer.close(WAIT).await.unwrap();
        let accepted = sending.await.unwrap();
        assert!(accepted > 0);
        let received = receiving.await.unwrap().unwrap();
        assert_eq!(received, (0..accepted).collect::<Vec<_>>(), "room {room}");
    }
}

/// The peer reads nothing: `close` returns at its deadline, and what is left has failed.
#[tokio::test]
async fn closing_the_writer_ends_at_its_deadline() {
    let (client, server) = pair_with_small_buffers().await;
    let (writer, mut reader) = driver::spawn(client, never_overloaded()).unwrap();
    for index in 0..60 {
        writer
            .send(numbered(index), SendOptions::new())
            .await
            .unwrap();
    }
    let counters = writer.clone();
    let closed = error_kind(writer.close(Duration::from_millis(50)).await);
    assert_eq!(closed, Some(std::io::ErrorKind::TimedOut));
    let overload = counters.overload();
    assert_eq!((overload.sent + overload.failed, overload.queued), (60, 0));
    assert!(overload.failed > 0, "{overload:?}");
    // The association ends once the peer reads: the reader does not wait for ever
    let received = numbers(&server, Duration::ZERO).await.unwrap();
    assert_eq!(received.len() as u64, overload.sent);
    let end = tokio::time::timeout(WAIT, reader.recv()).await.unwrap();
    assert!(end.is_none());
}

/// Two clones close: the earliest deadline counts, and its result is that of both.
#[tokio::test]
async fn the_earliest_deadline_of_two_writers_counts() {
    let (client, _server) = pair_with_small_buffers().await;
    let (writer, _reader) = driver::spawn(client, never_overloaded()).unwrap();
    for index in 0..60 {
        let sent = writer.send(numbered(index), SendOptions::new()).await;
        sent.unwrap();
    }
    let first = tokio::spawn(writer.clone().close(Duration::MAX));
    tokio::task::yield_now().await;
    let second = tokio::spawn(writer.clone().close(Duration::from_millis(50)));
    tokio::task::yield_now().await;
    let third = tokio::spawn(writer.close(Duration::MAX));
    for closing in [first, second, third] {
        let closed = tokio::time::timeout(WAIT, closing).await.unwrap();
        let closed = error_kind(closed.unwrap());
        assert_eq!(closed, Some(std::io::ErrorKind::TimedOut));
    }
}

/// A future of `close` that is dropped: the writer closes all the same, by its deadline.
#[tokio::test]
async fn a_dropped_close_goes_on() {
    let (client, _server) = pair_with_small_buffers().await;
    let (writer, _reader) = driver::spawn(client, never_overloaded()).unwrap();
    for index in 0..60 {
        let sent = writer.send(numbered(index), SendOptions::new()).await;
        sent.unwrap();
    }
    let counters = writer.clone();
    let closing = tokio::time::timeout(Duration::ZERO, writer.close(Duration::from_millis(50)));
    assert!(closing.await.is_err());
    let ended = async {
        while counters.overload().queued > 0 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    };
    tokio::time::timeout(WAIT, ended).await.unwrap();
    assert!(counters.overload().failed > 0);

    let (client, server) = pair().await;
    let (writer, _reader) = driver::spawn(client, never_overloaded()).unwrap();
    writer.send(numbered(0), SendOptions::new()).await.unwrap();
    {
        let mut closing = std::pin::pin!(writer.close(WAIT));
        std::future::poll_fn(|cx| {
            assert!(closing.as_mut().poll(cx).is_pending());
            std::task::Poll::Ready(())
        })
        .await;
    }
    assert_eq!(numbers(&server, Duration::ZERO).await.unwrap(), [0]);
}

/// `close` tells of a message that the writer dropped before, and delivers the others.
#[tokio::test]
async fn closing_the_writer_tells_of_a_dropped_message() {
    let (client, server) = pair().await;
    let (writer, _reader) = driver::spawn(client, never_overloaded()).unwrap();
    for (index, stream) in [(0, 0), (1, 60_000), (2, 1)] {
        let options = SendOptions::new().stream(stream);
        writer.send(numbered(index), options).await.unwrap();
    }
    let error = writer.close(WAIT).await.unwrap_err();
    assert_eq!(error.kind(), std::io::ErrorKind::InvalidInput);
    assert_eq!(
        error.to_string(),
        "dropped a message: invalid stream: expected 0 to 9, found 60000"
    );
    assert_eq!(numbers(&server, Duration::ZERO).await.unwrap(), [0, 2]);
}

/// The association had ended before `close`: it tells how. A peer that shut down has received
/// everything.
#[tokio::test]
async fn closing_the_writer_after_the_end_says_how_it_ended() {
    for aborted in [false, true] {
        let (client, server) = pair().await;
        let (writer, mut reader) = driver::spawn(client, never_overloaded()).unwrap();
        writer.send(numbered(0), SendOptions::new()).await.unwrap();
        server.recv().await.unwrap().unwrap();
        if aborted {
            server.options().set_linger(Some(Duration::ZERO)).unwrap();
        }
        drop(server);
        while reader.recv().await.is_some() {}
        let closed = error_kind(writer.close(WAIT).await);
        let end = aborted.then_some(std::io::ErrorKind::ConnectionReset);
        assert_eq!(closed, end);
    }
}

/// `shutdown` of an endpoint's writer: the peer receives what was queued for it before, then
/// the end. The other association goes on.
#[tokio::test]
async fn shutting_an_association_down_delivers_what_was_queued_for_it() {
    let (endpoint, first, first_id) = endpoint_and_peer().await;
    let second = Socket::new_v4(SocketToAssociation::OneToOne).unwrap();
    let second = second
        .connect(endpoint.local_addr().unwrap())
        .await
        .unwrap();
    second.send(b"hello", SendOptions::new()).await.unwrap();
    let NotificationOrData::Data(hello) = endpoint.recv().await.unwrap() else {
        panic!("not the message of the peer")
    };
    let second_id = hello.assoc_id;
    let events = [oxirush_sctp::Event::Association];
    endpoint.options().subscribe_events(&events).unwrap();
    let (writer, mut reader) = driver::spawn(endpoint, never_overloaded()).unwrap();
    let options = SendOptions::new();
    for index in 0..40 {
        writer.try_send(first_id, numbered(index), options).unwrap();
        writer
            .try_send(second_id, numbered(index), options)
            .unwrap();
    }
    writer.shutdown(first_id);
    // An association that the endpoint does not have
    writer.shutdown(second_id + 100);
    // After the shutdown: it fails
    writer.try_send(first_id, numbered(40), options).unwrap();
    writer.try_send(second_id, numbered(40), options).unwrap();
    let received = numbers(&first, Duration::ZERO).await.unwrap();
    assert_eq!(received, (0..40).collect::<Vec<_>>());
    let ended = loop {
        let received = tokio::time::timeout(WAIT, reader.recv()).await.unwrap();
        if let Some(Ok(NotificationOrData::Notification(notification))) = received {
            break notification;
        }
    };
    let oxirush_sctp::Notification::AssociationChange(change) = ended else {
        panic!("{ended:?}")
    };
    let complete = oxirush_sctp::AssocChangeState::ShutdownComplete;
    assert_eq!((change.assoc_id, change.state), (first_id, complete));
    let overload = settled(&writer, 81, 1).await;
    assert_eq!((overload.queued, overload.queued_octets), (0, 0));
    // The last writer goes after it asked for the shutdown
    writer.shutdown(second_id);
    drop(writer);
    let received = numbers(&second, Duration::ZERO).await.unwrap();
    assert_eq!(received, (0..41).collect::<Vec<_>>());
}
