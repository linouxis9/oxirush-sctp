//! Several tasks that send or receive on one socket at the same time: each of them ends.
use oxirush_sctp::{ConnectedSocket, NotificationOrData, SendOptions, Socket, SocketToAssociation};
use std::sync::Arc;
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
