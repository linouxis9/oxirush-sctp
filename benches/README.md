# Benchmarks of oxirush-sctp

These benchmarks send messages over the loopback interface. They need the SCTP
module of the kernel (`sudo modprobe sctp`).

| Command | Measures |
|---------|----------|
| `cargo bench --bench messages` | One message at a time, of 64 octets to 64 KiB |
| `./throughput.sh` | Messages a second, on two threads |
| `./compare.sh` | This crate, a C program, lksctp-tools and four other crates |

`CPUS=2,3 ROUNDS=3` before a script chooses the cores and the number of rounds.
`compare.sh` needs the library of lksctp-tools (`libsctp-dev`).

## Figures

Measured on an AMD Ryzen 7 5700G (16 threads) with Linux 7.0 and Rust 1.98.1,
on cores 2 and 3, on 2026-10-18. Nothing else ran on the machine. The crate was
at revision ea7c778, before version 0.2.0: the later versions are not measured
yet.

### One message at a time

A message is sent and received on one thread. It takes 8.0 µs for 200 octets
and 35 µs for 64 KiB. System calls take more than nine tenths of this time.

The sender calls `set_nodelay(true)`. Without it, a message takes 200 ms.

### Messages a second

Messages of 200 octets, from one task to another, on two threads. Each cell has
the messages a second and the CPU time of one message, with the work of the
kernel. It is the median of three runs, which were within 7 % of each other.

| | One message a call | 64 a call | The driver's writer |
|---|---|---|---|
| One association | 162,996, 11.0 µs | 377,303, 4.2 µs | 359,377, 4.6 µs |
| 1 client to an endpoint | 159,198, 11.2 µs | 376,426, 4.2 µs | |
| 100 clients to an endpoint | 148,290, 12.0 µs | 362,827, 4.3 µs | |
| 1,000 clients to an endpoint | 184,566, 10.4 µs | 348,603, 4.5 µs | |
| An endpoint to 1 association | 156,750, 11.3 µs | 368,662, 4.2 µs | 350,239, 4.7 µs |
| An endpoint to 100 associations | 54,184, 33.7 µs | 55,967, 32.8 µs | |

Linux slows down an endpoint that sends to many associations.
`net.sctp.sndbuf_policy=1` avoids this.

### Against other implementations

The C program uses the sockets of the kernel directly. The last column is the
time of the other implementation divided by the time of `send` and `recv` of
this crate. Below 1, the other one is faster. "About the same" means within
10 %: two builds of the same code can differ by that much.

Each figure is the median of three runs, which differed by 11 % at most.

| Loop | Implementation | ns a message | Cycles | Instructions | Allocations | Octets allocated | Peak memory | Other / this crate |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| Ping-pong, 200 octets | C | 7,694 | 35,694 | 25,729 | 0 | 0 | 1.9 MiB | about the same |
| | oxirush-sctp | 7,999 | 37,624 | 27,981 | 1 | 200 | 3.8 MiB | |
| | tokio-sctp 0.2.0 | 8,283 | 38,903 | 27,877 | 0 | 0 | 3.7 MiB | about the same |
| | async-sctp 1.0.0 | 8,698 | 40,881 | 31,430 | 1 | 65,536 | 3.7 MiB | about the same |
| | lksctp 0.1.0 | 8,137 | 38,262 | 27,373 | 0 | 0 | 3.7 MiB | about the same |
| | sctp-rs 0.3.1 | 7,998 | 37,587 | 28,428 | 5 | 4,648 | 3.7 MiB | about the same |
| Ping-pong, 16 KiB | C | 10,094 | 47,833 | 31,380 | 0 | 0 | 1.9 MiB | about the same |
| | oxirush-sctp | 11,170 | 54,904 | 36,240 | 1 | 16,384 | 3.8 MiB | |
| | tokio-sctp 0.2.0 | 10,809 | 53,220 | 34,064 | 0 | 0 | 3.8 MiB | about the same |
| | async-sctp 1.0.0 | 11,724 | 57,761 | 37,994 | 1 | 65,536 | 3.8 MiB | about the same |
| | lksctp 0.1.0 | 10,814 | 53,420 | 33,617 | 0 | 0 | 3.8 MiB | about the same |
| | sctp-rs 0.3.1 | fails: EAGAIN | | | | | | |
| 200 octets, one association, two threads | C | 7,045 | 49,551 | 32,047 | 0 | 0 | 2.2 MiB | about the same |
| | C, `sendmmsg` and `recvmmsg` | 2,278 | 15,210 | 11,684 | 0 | 0 | 2.4 MiB | 0.32x |
| | oxirush-sctp | 7,118 | 51,647 | 36,053 | 1 | 200 | 4.3 MiB | |
| | oxirush-sctp, `send_many` and `recv_many` | 2,713 | 18,869 | 14,927 | 1 | 201 | 4.3 MiB | 0.38x |
| | tokio-sctp 0.2.0 | 7,306 | 52,740 | 36,026 | 0 | 0 | 4.3 MiB | about the same |
| | async-sctp 1.0.0 | 7,301 | 53,070 | 39,312 | 1 | 65,536 | 4.2 MiB | about the same |
| | lksctp 0.1.0 | 7,232 | 51,586 | 35,473 | 0 | 0 | 4.3 MiB | about the same |
| | sctp-rs 0.3.1 | 7,283 | 53,084 | 36,727 | 5 | 4,648 | 4.1 MiB | about the same |
| 200 octets, 100 associations, two threads | C | 7,808 | 53,464 | 34,948 | 0 | 0 | 2.2 MiB | about the same |
| | C, `sendmmsg` and `recvmmsg` | 2,388 | 15,699 | 11,889 | 0 | 0 | 2.4 MiB | 0.31x |
| | oxirush-sctp | 7,756 | 59,391 | 40,665 | 1 | 222 | 4.5 MiB | |
| | oxirush-sctp, `send_many` and `recv_many` | 2,805 | 19,489 | 15,067 | 1 | 202 | 5.3 MiB | 0.36x |
| | tokio-sctp 0.2.0 | 7,988 | 60,665 | 40,906 | 0 | 22 | 4.5 MiB | about the same |
| | async-sctp 1.0.0 | 7,313 | 65,934 | 48,033 | 1 | 65,558 | 16.9 MiB | about the same |
| | lksctp 0.1.0 | 7,530 | 57,662 | 39,983 | 0 | 22 | 16.8 MiB | about the same |
| | sctp-rs 0.3.1 | 7,814 | 59,630 | 41,317 | 5 | 4,670 | 5.4 MiB | about the same |

## Fair comparison

- Every implementation runs the same loop, on the same cores.
- Every socket sends small messages at once, and has a receive buffer of 4 MiB.
- The sender is at most 4,096 messages ahead of the receiver. Otherwise Linux
  drops packets, and the benchmark measures retransmissions.

[`compare/src/main.rs`](compare/src/main.rs) and
[`compare/sctp.c`](compare/sctp.c) have the loops.

## One case of `throughput`

```sh
# Scenario, octets, messages, associations, messages in one call
cargo run --release --bin throughput -- pair 200 300000 1 64
```

| Scenario | Sends | Receives |
|----------|-------|----------|
| `pair` | a connected socket | a connected socket |
| `to-endpoint` | a connected socket for each association | one endpoint |
| `from-endpoint` | one endpoint | a connected socket for each association |

The last argument is 1 for `send` and `recv`, and more for `send_many` and
`recv_many`. `64:1` sends 64 messages in one call and receives one. `driver:64`
sends through a `driver::Writer`.

## Profile

```sh
cargo bench --bench messages -- --profile-time 10 send-recv/65536
go tool pprof -top target/criterion/send-recv/65536/profile/profile.pb
```

With `PROFILE=flamegraph`, the profile is `flamegraph.svg` in the same directory.
