//! The network between the processes, in front of an echo server: each fault, and the network
//! healed after it. Then the two places where it goes, around the proxy of a deployment.
//!
//! That nothing passes is seen without waiting a while: another connection of the same network,
//! which works, goes and comes back many times meanwhile. The tests run on a single thread, so
//! what the first one sent would have arrived long before.

use std::future::Future;
use std::io::{Read, Write};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpSocket, TcpStream};
use tokio::sync::mpsc::{unbounded_channel, UnboundedReceiver};
use zemdb_e2e::{Deployment, Link, Rule, Way, ADMIN_SECRET};

/// Fails a test that hangs.
async fn within<T>(what: impl Future<Output = T>) -> T {
    let limit = Duration::from_secs(60);
    (tokio::time::timeout(limit, what).await).expect("a test that hangs")
}

/// What the server got: the connection and the bytes, none when that end closed.
type Got = UnboundedReceiver<(usize, Vec<u8>)>;

/// A network in front of an echo server.
async fn echo() -> (Link, Got) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let (tell, got) = unbounded_channel();
    tokio::spawn(async move {
        let mut n = 0;
        loop {
            let (mut end, _) = listener.accept().await.unwrap();
            end.set_nodelay(true).unwrap();
            let (of, tell) = (n, tell.clone());
            n += 1;
            tokio::spawn(async move {
                let mut buffer = vec![0; 64 * 1024];
                loop {
                    let len = end.read(&mut buffer).await.unwrap_or(0);
                    let _ = tell.send((of, buffer[..len].to_vec()));
                    if len == 0 || end.write_all(&buffer[..len]).await.is_err() {
                        return;
                    }
                }
            });
        }
    });
    (Link::to(port).await.unwrap(), got)
}

async fn connect(link: &Link) -> TcpStream {
    let address = ("127.0.0.1", link.port());
    TcpStream::connect(address).await.unwrap()
}

/// Sends `text` and waits for its echo.
async fn trip(end: &mut TcpStream, text: &str) {
    end.write_all(text.as_bytes()).await.unwrap();
    echoed(end, text).await;
}

/// A byte from an end to the other.
async fn trip_between(from: &mut TcpStream, to: &mut TcpStream) {
    from.write_all(b"a").await.unwrap();
    within(to.read_exact(&mut [0; 1])).await.unwrap();
}

async fn echoed(end: &mut TcpStream, text: &str) {
    let mut back = vec![0; text.len()];
    within(end.read_exact(&mut back)).await.unwrap();
    assert_eq!(String::from_utf8(back).unwrap(), text);
}

/// Goes and comes back many times: whatever another connection had to pass, passed.
async fn meanwhile(works: &mut TcpStream) {
    for _ in 0..50 {
        trip(works, "works").await;
    }
}

/// Whether `end` has nothing to read, not even that it was closed.
fn silent(end: &TcpStream) -> bool {
    let read = end.try_read(&mut [0; 1]);
    read.is_err_and(|err| err.kind() == std::io::ErrorKind::WouldBlock)
}

/// Waits until `end` is closed, and gives what it got before.
async fn closed(end: &mut TcpStream) -> Vec<u8> {
    let (mut got, mut buffer) = (Vec::new(), [0; 4096]);
    loop {
        match within(end.read(&mut buffer)).await {
            // An end that closes with something unread resets the connection.
            Ok(0) | Err(_) => return got,
            Ok(len) => got.extend_from_slice(&buffer[..len]),
        }
    }
}

/// What the server got of the connection `n`, until it has `len` bytes or that end closed.
async fn received(got: &mut Got, n: usize, len: usize) -> Vec<u8> {
    let mut bytes = Vec::new();
    while bytes.len() < len {
        match within(got.recv()).await.unwrap() {
            (of, more) if of == n && more.is_empty() => break,
            (of, more) if of == n => bytes.extend(more),
            _ => {}
        }
    }
    bytes
}

/// `rule` for the connection 0, and the others work.
fn first(rule: Rule) -> impl Fn(usize) -> Rule + Send + Sync + 'static {
    move |n| if n == 0 { rule } else { Rule::default() }
}

fn up(up: Way) -> Rule {
    let down = Way::Pass;
    Rule { up, down }
}

fn down(down: Way) -> Rule {
    let up = Way::Pass;
    Rule { up, down }
}

#[tokio::test]
async fn a_network_that_works_passes_every_byte_and_the_end_of_each_direction() {
    let (link, _got) = echo().await;
    let sent: Vec<u8> = (0..3_000_000_u32).map(|n| (n % 251) as u8).collect();
    let (mut read, mut write) = connect(&link).await.into_split();
    let expected = sent.clone();
    let writing = tokio::spawn(async move {
        write.write_all(&sent).await.unwrap();
        // Only this direction ends: what is on its way back still arrives.
        write.shutdown().await.unwrap();
        write
    });
    let mut back = Vec::new();
    within(read.read_to_end(&mut back)).await.unwrap();
    assert!(back == expected, "{} bytes", back.len());
    writing.await.unwrap();
    assert_eq!(link.accepted(), 1);
}

#[tokio::test]
async fn a_cut_closes_the_connections_and_refuses_the_new_ones() {
    let (link, mut got) = echo().await;
    let mut open = connect(&link).await;
    trip(&mut open, "before").await;
    link.cut();
    assert!(closed(&mut open).await.is_empty());
    // The server is told, too.
    assert_eq!(received(&mut got, 0, usize::MAX).await, b"before");
    let mut refused = connect(&link).await;
    let _ = refused.write_all(b"lost").await;
    assert!(closed(&mut refused).await.is_empty());

    link.heal();
    let mut open = connect(&link).await;
    trip(&mut open, "after").await;
    assert_eq!(link.accepted(), 3);
    // The refused one never reached the server.
    assert_eq!(received(&mut got, 1, 5).await, b"after");

    // Also one that lasts nothing, and of a muted connection.
    link.set(Rule::both(Way::Mute));
    link.cut();
    link.heal();
    assert!(closed(&mut open).await.is_empty());
}

#[tokio::test]
async fn a_muted_connection_stays_open_and_what_it_held_arrives_once_healed() {
    let (link, mut got) = echo().await;
    let (mut muted, mut works) = (connect(&link).await, connect(&link).await);
    trip(&mut muted, "before").await;
    link.each(first(Rule::both(Way::Mute)));
    muted.write_all(b"held").await.unwrap();
    meanwhile(&mut works).await;
    assert!(silent(&muted));
    link.heal();
    echoed(&mut muted, "held").await;

    // Nor does the server know that the end closed, until the network heals.
    link.each(first(Rule::both(Way::Mute)));
    drop(muted);
    meanwhile(&mut works).await;
    let mut all = Vec::new();
    while let Ok((n, bytes)) = got.try_recv() {
        assert!(n != 0 || !bytes.is_empty(), "the end was closed");
        all.extend((n == 0).then_some(bytes).into_iter().flatten());
    }
    assert_eq!(all, b"beforeheld");
    link.heal();
    assert!(received(&mut got, 0, usize::MAX).await.is_empty());
}

#[tokio::test]
async fn a_connection_muted_in_a_direction_passes_the_other() {
    let (link, mut got) = echo().await;
    let (mut muted, mut works) = (connect(&link).await, connect(&link).await);
    trip(&mut muted, "a").await;
    received(&mut got, 0, 1).await;

    // Its replies are lost: the server got the request.
    link.each(first(down(Way::Mute)));
    muted.write_all(b"request").await.unwrap();
    assert_eq!(received(&mut got, 0, 7).await, b"request");
    meanwhile(&mut works).await;
    assert!(silent(&muted));
    // With its requests muted instead, the reply arrives and the next request does not.
    link.each(first(up(Way::Mute)));
    echoed(&mut muted, "request").await;
    muted.write_all(b"next").await.unwrap();
    meanwhile(&mut works).await;
    while let Ok((n, _)) = got.try_recv() {
        assert_ne!(n, 0);
    }
    link.heal();
    echoed(&mut muted, "next").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn no_byte_passes_once_a_change_returned() {
    // The network runs in other threads, and each change comes at another moment of its work.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let link = Link::to(listener.local_addr().unwrap().port()).await;
    let link = link.unwrap();
    let mut from = connect(&link).await;
    let (mut to, _) = within(listener.accept()).await.unwrap();
    trip_between(&mut from, &mut to).await;
    from.set_nodelay(true).unwrap();
    // Without tokio, which only looks at a socket again after an event.
    let (mut from, mut to) = (from.into_std().unwrap(), to.into_std().unwrap());
    let mut buffer = vec![0; 64 * 1024];
    for n in 0..2_000 {
        from.write_all(&[7; 100]).unwrap();
        let sent = Instant::now();
        while sent.elapsed() < Duration::from_nanos(n % 100 * 400) {}
        link.set(up(Way::Mute));
        // What passed before is all here.
        while to.read(&mut buffer).is_ok() {}
        let muted = Instant::now();
        while muted.elapsed() < Duration::from_micros(20) {
            assert!(to.read(&mut buffer).is_err(), "at the change {n}");
        }
        link.heal();
    }
}

#[tokio::test]
async fn a_muted_connection_makes_its_sender_wait_and_holds_no_more() {
    const LIMIT: usize = 256 << 20;
    let (link, _got) = echo().await;
    let (muted, mut works) = (connect(&link).await, connect(&link).await);
    link.each(first(Rule::both(Way::Mute)));
    // Until the sockets take no more, however often the network runs meanwhile.
    let (chunk, mut sent, mut full) = (vec![7; 1 << 20], 0, 0);
    while full < 50 {
        match muted.try_write(&chunk) {
            Ok(len) => (sent, full) = (sent + len, 0),
            Err(_) => full += 1,
        }
        assert!(sent < LIMIT, "the network holds what a muted end sends");
        trip(&mut works, "works").await;
    }
    assert!(silent(&muted));
    link.heal();
    let mut back = 0;
    let mut muted = muted;
    let mut buffer = vec![0; 1 << 20];
    while back < sent {
        let len = within(muted.read(&mut buffer)).await.unwrap();
        assert!(len > 0 && buffer[..len].iter().all(|byte| *byte == 7));
        back += len;
    }
    assert_eq!(back, sent);
    trip(&mut muted, "after").await;
}

#[tokio::test]
async fn a_delayed_connection_arrives_after_one_that_sent_later() {
    let (link, mut got) = echo().await;
    let (mut slow, mut fast) = (connect(&link).await, connect(&link).await);
    trip(&mut slow, "a").await;
    received(&mut got, 0, 1).await;
    link.each(first(up(Way::Delay(Duration::from_secs(3600)))));
    slow.write_all(b"first").await.unwrap();
    trip(&mut fast, "second").await;
    meanwhile(&mut fast).await;
    let (n, bytes) = got.recv().await.unwrap();
    assert_eq!((n, bytes.as_slice()), (1, b"second".as_slice()));
    while let Ok((n, _)) = got.try_recv() {
        assert_ne!(n, 0);
    }
    // Healed, it does not wait for the rest of its delay.
    link.heal();
    echoed(&mut slow, "first").await;

    // Its end is delayed too.
    let mut ends = connect(&link).await;
    trip(&mut ends, "ends").await;
    received(&mut got, 2, 4).await;
    let hour = Way::Delay(Duration::from_secs(3600));
    link.each(move |n| if n == 2 { up(hour) } else { Rule::default() });
    ends.shutdown().await.unwrap();
    meanwhile(&mut fast).await;
    assert!(silent(&ends));
    link.heal();
    assert!(closed(&mut ends).await.is_empty());

    // A delay of each direction ends by itself.
    let delay = Duration::from_millis(40);
    link.set(Rule::both(Way::Delay(delay)));
    let started = Instant::now();
    trip(&mut slow, "both").await;
    assert!(started.elapsed() >= delay * 2);
}

#[tokio::test]
async fn a_limited_connection_drips_and_the_others_do_not() {
    let (link, mut got) = echo().await;
    let (mut slow, mut fast) = (connect(&link).await, connect(&link).await);
    trip(&mut slow, "a").await;
    received(&mut got, 0, 1).await;
    // 200 bytes at 1000 in a second, in pieces.
    link.each(first(up(Way::Rate(1000))));
    let text = "x".repeat(200);
    let started = Instant::now();
    slow.write_all(text.as_bytes()).await.unwrap();
    let (_, piece) = within(got.recv()).await.unwrap();
    assert!(piece.len() < text.len());
    echoed(&mut slow, &text).await;
    assert!(started.elapsed() >= Duration::from_millis(200));

    // One that would take hours ends once healed, and the other one did not wait for it.
    link.each(first(down(Way::Rate(0))));
    let text = "y".repeat(20_000);
    slow.write_all(text.as_bytes()).await.unwrap();
    trip(&mut fast, "fast").await;
    link.heal();
    echoed(&mut slow, &text).await;
}

#[tokio::test]
async fn a_connection_cut_after_some_bytes_passes_exactly_those() {
    let (link, mut got) = echo().await;
    let (mut end, mut works) = (connect(&link).await, connect(&link).await);
    trip(&mut end, "before").await;
    received(&mut got, 0, 6).await;
    // They count from the fault, not from the start of the connection.
    link.each(first(up(Way::CutAfter(7))));
    end.write_all(b"a frame that is split").await.unwrap();
    assert_eq!(received(&mut got, 0, usize::MAX).await, b"a frame");
    closed(&mut end).await;
    trip(&mut works, "works").await;

    // In the other direction, and in more than a piece.
    link.each(|_| down(Way::CutAfter(100_000)));
    let mut end = connect(&link).await;
    let sent = vec![1; 150_000];
    end.write_all(&sent).await.unwrap();
    assert_eq!(closed(&mut end).await.len(), 100_000);

    link.heal();
    let mut end = connect(&link).await;
    trip(&mut end, "after").await;
}

#[tokio::test]
async fn a_connection_cut_in_a_direction_closes_in_both() {
    // A server that neither replies nor closes when its client does.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let link = Link::to(listener.local_addr().unwrap().port()).await;
    let link = link.unwrap();
    link.set(up(Way::CutAfter(3)));
    let mut end = connect(&link).await;
    let (mut server, _) = within(listener.accept()).await.unwrap();
    end.write_all(b"frame").await.unwrap();
    assert_eq!(closed(&mut server).await, b"fra");
    assert!(closed(&mut end).await.is_empty());
}

#[tokio::test]
async fn a_reply_arrives_from_a_server_that_closes_with_the_request_half_read() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let link = Link::to(listener.local_addr().unwrap().port()).await;
    let link = link.unwrap();
    let (other, _got) = echo().await;
    let mut works = connect(&other).await;
    let (mut read, mut write) = connect(&link).await.into_split();
    let (mut server, _) = within(listener.accept()).await.unwrap();
    // The request fails to pass while the reply is still on its way.
    link.set(down(Way::Mute));
    let writing = tokio::spawn(async move { while write.write_all(&[7; 4096]).await.is_ok() {} });
    server.read_exact(&mut [0; 100]).await.unwrap();
    server.write_all(b"too large").await.unwrap();
    drop(server);
    meanwhile(&mut works).await;
    link.heal();
    let mut reply = [0; 9];
    within(read.read_exact(&mut reply)).await.unwrap();
    assert_eq!(&reply, b"too large");
    within(writing).await.unwrap();
}

#[tokio::test]
async fn a_connection_made_while_it_is_muted_reaches_the_server_once_healed() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (link, _got) = echo().await;
    let mut works = connect(&link).await;
    // The same, to a server that is down.
    drop(listener);
    let down = Link::to(address.port()).await.unwrap();
    down.set(Rule::both(Way::Mute));
    let mut muted = connect(&down).await;
    meanwhile(&mut works).await;
    assert!(silent(&muted));
    let listener = TcpListener::bind(address).await.unwrap();
    down.heal();
    let (mut server, _) = within(listener.accept()).await.unwrap();
    server.write_all(b"up").await.unwrap();
    echoed(&mut muted, "up").await;
    // Cut meanwhile, it closes too.
    down.set(Rule::both(Way::Mute));
    let mut muted = connect(&down).await;
    meanwhile(&mut works).await;
    down.cut();
    assert!(closed(&mut muted).await.is_empty());
}

#[tokio::test]
async fn little_was_on_its_way_to_a_slow_reader_once_muted() {
    let (link, _got) = echo().await;
    // One that takes little by itself, and that does not read what comes back.
    let socket = TcpSocket::new_v4().unwrap();
    socket.set_recv_buffer_size(32 * 1024).unwrap();
    let address = ([127, 0, 0, 1], link.port()).into();
    let (read, mut write) = socket.connect(address).await.unwrap().into_split();
    let writing = tokio::spawn(async move { while write.write_all(&[7; 4096]).await.is_ok() {} });
    let mut works = connect(&link).await;
    meanwhile(&mut works).await;
    link.each(first(down(Way::Mute)));
    let (mut late, mut empty, mut buffer) = (0, 0, vec![0; 64 * 1024]);
    while empty < 50 {
        match read.try_read(&mut buffer) {
            Ok(len) => (late, empty) = (late + len, 0),
            Err(_) => empty += 1,
        }
        trip(&mut works, "works").await;
    }
    assert!(late < 1 << 20, "{late} bytes");
    link.cut();
    writing.await.unwrap();
}

#[tokio::test]
async fn a_network_dropped_closes_its_connections() {
    let (link, _got) = echo().await;
    let mut end = connect(&link).await;
    trip(&mut end, "before").await;
    let address = ("127.0.0.1", link.port());
    drop(link);
    closed(&mut end).await;
    // Nobody listens there any more.
    within(async { while TcpStream::connect(address).await.is_ok() {} }).await;
}

/// The status of a request to the Control Plane at `url`.
async fn status(client: &reqwest::Client, url: &str) -> reqwest::Result<u16> {
    let request = client.get(format!("{url}/admin/rooms/none"));
    let reply = request.bearer_auth(ADMIN_SECRET).send().await?;
    Ok(reply.status().as_u16())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_client_cut_from_the_proxy_gets_no_reply_and_the_others_do() {
    let deployment = Deployment::start("link-client", &[]).await.unwrap();
    let client = deployment.client().unwrap();
    let link = deployment.link().await.unwrap();
    let url = deployment.url_through(&link);
    assert_eq!(status(&client, &url).await.unwrap(), 404);
    link.cut();
    assert!(status(&client, &url).await.is_err());
    assert_eq!(status(&client, &deployment.url()).await.unwrap(), 404);
    link.heal();
    assert_eq!(status(&client, &url).await.unwrap(), 404);
    deployment.finish().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_server_cut_from_the_proxy_is_a_502_until_the_network_heals() {
    let (mut deployment, link) = Deployment::start_apart("link-server", &[]).await.unwrap();
    let client = deployment.client().unwrap();
    let url = deployment.url();
    assert_eq!(status(&client, &url).await.unwrap(), 404);
    link.cut();
    assert_eq!(status(&client, &url).await.unwrap(), 502);
    link.heal();
    assert_eq!(status(&client, &url).await.unwrap(), 404);
    // The server behind it starts again as without it.
    deployment.server.kill().unwrap();
    assert_eq!(status(&client, &url).await.unwrap(), 502);
    deployment.start_server().await.unwrap();
    assert_eq!(status(&client, &url).await.unwrap(), 404);
    deployment.finish().await.unwrap();
}
