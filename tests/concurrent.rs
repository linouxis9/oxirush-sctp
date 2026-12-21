//! Several tasks that send or receive on one socket at the same time: each of them ends.
use oxirush_sctp::{ConnectedSocket, NotificationOrData, SendOptions, Socket, SocketToAssociation};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

async fn pair() -> (ConnectedSocket, ConnectedSocket) {
    let socket = Socket::new_v4(SocketToAssociation::OneToOne).unwrap();
    socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let listener = socket.listen(5).unwrap();
    let client = Socket::new_v4(SocketToAssociation::OneToOne).unwrap();
    client.options().set_nodelay(true).unwrap();
    client.options().set_send_buffer_size(8192).unwrap();
    let client = client
        .connect(listener.local_addr().unwrap())
        .await
        .unwrap();
    let (server, _) = listener.accept().await.unwrap();
    (client, server)
}

/// Eight tasks wait for room in the send buffer of one socket: each sends all its messages.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_waiting_sender_goes_on() {
    let (client, server) = pair().await;
    let client = Arc::new(client);
    let senders: Vec<_> = (0..8_u32)
        .map(|task| {
            let client = client.clone();
            tokio::spawn(async move {
                let options = SendOptions::new().ppid(task);
                for index in 0..200 {
                    if index % 2 == 0 {
                        client.send(&[7; 2000], options).await.unwrap();
                    } else {
                        let sent = client.send_many(&[(&[7; 2000][..], options)]).await;
                        assert_eq!(sent.unwrap(), 1);
                    }
                }
            })
        })
        .collect();
    let mut counts = [0; 8];
    for _ in 0..1600 {
        let received = tokio::time::timeout(Duration::from_secs(20), server.recv()).await;
        if let Some(NotificationOrData::Data(message)) = received.unwrap().unwrap() {
            counts[message.ppid as usize] += 1;
        }
    }
    assert_eq!(counts, [200; 8]);
    for sender in senders {
        sender.await.unwrap();
    }
}

/// Four tasks wait in `recv_many` of one socket: four messages, one at a time, are received,
/// and the end of the association ends every task.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_waiting_receiver_of_batches_ends() {
    let (client, server) = pair().await;
    let server = Arc::new(server);
    let receivers: Vec<_> = (0..4)
        .map(|_| {
            let server = server.clone();
            tokio::spawn(async move {
                let mut out = Vec::new();
                while server.recv_many(&mut out, 1).await.unwrap() > 0 {}
                out.len()
            })
        })
        .collect();
    for _ in 0..4 {
        tokio::time::sleep(Duration::from_millis(20)).await;
        client.send(b"ping", SendOptions::new()).await.unwrap();
    }
    drop(client);
    let mut received = 0;
    for receiver in receivers {
        let ended = tokio::time::timeout(Duration::from_secs(10), receiver).await;
        received += ended.expect("a receiver still waits").unwrap();
    }
    assert_eq!(received, 4);
}

/// A task that finds each message ready, or room for each, lets the other tasks of its thread
/// run all the same.
#[tokio::test]
async fn a_loop_of_receives_or_of_sends_lets_other_tasks_run() {
    const MESSAGES: usize = 400;
    let (client, server) = pair().await;
    client.options().set_send_buffer_size(1 << 20).unwrap();
    let turns = Arc::new(AtomicUsize::new(0));
    let other = tokio::spawn({
        let turns = turns.clone();
        async move {
            loop {
                turns.fetch_add(1, Ordering::Relaxed);
                tokio::task::yield_now().await;
            }
        }
    });
    tokio::task::yield_now().await;
    let before = turns.load(Ordering::Relaxed);
    for _ in 0..MESSAGES {
        client.send(b"one", SendOptions::new()).await.unwrap();
    }
    let sent = turns.load(Ordering::Relaxed);
    assert!(sent > before, "no other task ran during the sends");
    while client.status().unwrap().unacked_data != 0 {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let before = turns.load(Ordering::Relaxed);
    for _ in 0..MESSAGES {
        assert!(server.recv().await.unwrap().is_some());
    }
    let received = turns.load(Ordering::Relaxed);
    assert!(received > before, "no other task ran during the receives");
    other.abort();
}
