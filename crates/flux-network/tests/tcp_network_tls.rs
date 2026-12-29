//! Transport-level TLS behaviour: the handshake gates the lifecycle, and
//! framing happens inside the session.

use std::{
    alloc::{GlobalAlloc, Layout, System},
    cell::Cell,
    io::{Read, Write},
    net::{Ipv4Addr, SocketAddr, TcpListener},
    sync::{
        Arc,
        atomic::{AtomicIsize, AtomicUsize, Ordering},
        mpsc,
    },
    thread,
    time::{Duration, Instant},
};

use flux_network::{
    Framing, Network, NetworkEvent, ReplayPolicy, TcpGroupConfig,
    tls::{
        Session,
        rustls::{
            self, ClientConfig, RootCertStore, ServerConfig, ServerConnection,
            pki_types::PrivatePkcs8KeyDer,
        },
    },
};

/// Tracks the live heap of threads that opt in, for the one test that
/// bounds the server's memory.
struct Tracking;
static LIVE: AtomicIsize = AtomicIsize::new(0);
static PEAK: AtomicIsize = AtomicIsize::new(0);
thread_local!(static TRACKING: Cell<bool> = const { Cell::new(false) });

fn track(delta: isize) {
    if TRACKING.with(Cell::get) {
        let live = LIVE.fetch_add(delta, Ordering::Relaxed) + delta;
        PEAK.fetch_max(live, Ordering::Relaxed);
    }
}

// SAFETY: forwards to `System`, only counting sizes.
unsafe impl GlobalAlloc for Tracking {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        track(layout.size() as isize);
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        track(-(layout.size() as isize));
        unsafe { System.dealloc(ptr, layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        track(size as isize - layout.size() as isize);
        unsafe { System.realloc(ptr, layout, size) }
    }
}

#[global_allocator]
static ALLOCATOR: Tracking = Tracking;

const TIMEOUT: Duration = Duration::from_secs(10);
const HANDSHAKE_DELAY: Duration = Duration::from_millis(250);
const HELLO: &[u8] = b"on-connect";

fn provider() -> Arc<rustls::crypto::CryptoProvider> {
    Arc::new(rustls::crypto::aws_lc_rs::default_provider())
}

/// A length-prefixed frame as the transport writes it.
fn frame(payload: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    out.extend_from_slice(&0u64.to_le_bytes());
    out.extend_from_slice(payload);
    out
}

/// Reads one length-prefixed frame's payload.
fn read_frame(tls: &mut impl Read) -> Vec<u8> {
    let mut header = [0u8; 12];
    tls.read_exact(&mut header).unwrap();
    let len = u32::from_le_bytes(header[..4].try_into().unwrap()) as usize;
    let mut payload = vec![0u8; len];
    tls.read_exact(&mut payload).unwrap();
    payload
}

#[test]
fn connected_waits_for_the_handshake_and_frames_travel_encrypted() {
    let key = rcgen::generate_simple_self_signed(vec!["localhost".to_owned()]).unwrap();
    let cert = key.cert.der().clone();
    let server_config = Arc::new(
        ServerConfig::builder_with_provider(provider())
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(
                vec![cert.clone()],
                PrivatePkcs8KeyDer::from(key.signing_key.serialize_der()).into(),
            )
            .unwrap(),
    );
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let addr = listener.local_addr().unwrap();
    let (echo_tx, echo_rx) = mpsc::channel();
    thread::spawn(move || {
        let (mut socket, _) = listener.accept().unwrap();
        // The socket is connected well before the handshake even starts, so a
        // client that announced on connect would announce during this window.
        thread::sleep(HANDSHAKE_DELAY);
        let mut conn = ServerConnection::new(server_config).unwrap();
        conn.complete_io(&mut socket).unwrap();
        let mut tls = rustls::Stream::new(&mut conn, &mut socket);
        tls.write_all(&frame(b"welcome")).unwrap();
        tls.flush().unwrap();
        echo_tx.send(read_frame(&mut tls)).unwrap();
        echo_tx.send(read_frame(&mut tls)).unwrap();
        tls.write_all(&frame(b"pong")).unwrap();
        tls.flush().unwrap();
        // Holds the connection open until the test drops the receiver.
        while echo_tx.send(Vec::new()).is_ok() {
            thread::sleep(Duration::from_millis(5));
        }
    });

    let mut roots = RootCertStore::empty();
    roots.add_parsable_certificates(vec![cert]);
    let client_config = Arc::new(
        ClientConfig::builder_with_provider(provider())
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth(),
    );
    let mut network = Network::default();
    let group = network.add_group(TcpGroupConfig {
        name: "tls-client",
        framing: Framing::LengthPrefixed,
        on_connect_msg: Some(HELLO.to_vec()),
        replay: ReplayPolicy::Drop,
        ..TcpGroupConfig::default()
    });
    let token =
        network.connect_tls(group, addr, Session::new("localhost").with_config(client_config));

    let mut connected = 0;
    let mut received = Vec::new();
    let poll = |network: &mut Network, connected: &mut usize, received: &mut Vec<Vec<u8>>| {
        network.poll_with(|event| match event {
            NetworkEvent::Connected { token: got, .. } => {
                assert_eq!(got, token);
                *connected += 1;
            }
            NetworkEvent::Message { payload, .. } => {
                assert!(*connected > 0, "Connected must precede plaintext");
                received.push(payload.to_vec());
            }
            NetworkEvent::Disconnected { .. } => panic!("the connection dropped"),
            NetworkEvent::Accepted { .. } => {}
        });
        thread::sleep(Duration::from_millis(1));
    };

    // Nothing may be announced while the peer has not started the handshake.
    let quiet = Instant::now() + HANDSHAKE_DELAY;
    while Instant::now() < quiet {
        poll(&mut network, &mut connected, &mut received);
        assert_eq!(connected, 0, "Connected arrived before the handshake completed");
    }

    let deadline = Instant::now() + TIMEOUT;
    while Instant::now() < deadline && received.len() < 2 {
        poll(&mut network, &mut connected, &mut received);
        if connected == 1 {
            // A send accepted right after Connected must reach the peer.
            assert!(network.send_with(token, |buf| buf.extend_from_slice(b"ping")));
            connected += 1;
        }
    }

    assert_eq!(connected, 2, "the handshake never completed");
    assert_eq!(received, [b"welcome".to_vec(), b"pong".to_vec()]);
    // The server saw both payloads decrypted and correctly framed.
    assert_eq!(echo_rx.recv().unwrap(), HELLO);
    assert_eq!(echo_rx.recv().unwrap(), b"ping");
    drop(echo_rx);
}

#[test]
fn a_peer_that_never_speaks_tls_is_redialled_silently() {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let addr: SocketAddr = listener.local_addr().unwrap();
    let accepts = Arc::new(AtomicUsize::new(0));
    let counter = accepts.clone();
    let (keep_tx, keep_rx) = mpsc::channel();
    thread::spawn(move || {
        for socket in listener.incoming() {
            // Accepts and then stays silent: never a byte of TLS.
            keep_tx.send(socket.unwrap()).unwrap();
            counter.fetch_add(1, Ordering::Relaxed);
        }
    });

    let mut network = Network::default();
    let group = network.add_group(TcpGroupConfig {
        name: "tls-stalled",
        handshake_timeout: flux_timing::Duration::from_millis(200),
        reconnect_interval: flux_timing::Duration::from_millis(100),
        replay: ReplayPolicy::Drop,
        ..TcpGroupConfig::default()
    });
    let _token = network.connect_tls(group, addr, Session::new("localhost"));

    let mut lifecycle = 0;
    let deadline = Instant::now() + Duration::from_millis(1200);
    while Instant::now() < deadline {
        network.poll_with(|event| match event {
            NetworkEvent::Connected { .. } | NetworkEvent::Disconnected { .. } => lifecycle += 1,
            _ => {}
        });
        thread::sleep(Duration::from_millis(1));
    }
    assert_eq!(lifecycle, 0, "a handshake that never completed was announced");
    assert!(accepts.load(Ordering::Relaxed) >= 2, "the stalled handshake was never redialled");
    drop(keep_rx);
}

fn server_config(alpn: &[&[u8]]) -> (Arc<ServerConfig>, Arc<ClientConfig>) {
    let key = rcgen::generate_simple_self_signed(vec!["localhost".to_owned()]).unwrap();
    let cert = key.cert.der().clone();
    let mut server = ServerConfig::builder_with_provider(provider())
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(
            vec![cert.clone()],
            PrivatePkcs8KeyDer::from(key.signing_key.serialize_der()).into(),
        )
        .unwrap();
    server.alpn_protocols = alpn.iter().map(|p| p.to_vec()).collect();
    let mut roots = RootCertStore::empty();
    roots.add(cert).unwrap();
    let client = ClientConfig::builder_with_provider(provider())
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    (Arc::new(server), Arc::new(client))
}

/// Polls a raw TLS listener, echoing every received chunk, until a
/// disconnect. Returns the lifecycle it saw.
fn serve_echo(
    server: Arc<ServerConfig>,
    handshake_timeout: Duration,
) -> (SocketAddr, thread::JoinHandle<Vec<&'static str>>) {
    let probe = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let addr = probe.local_addr().unwrap();
    drop(probe);
    let (ready_tx, ready_rx) = mpsc::channel();
    let handle = thread::spawn(move || {
        let mut net = Network::default();
        let group = net.add_group(TcpGroupConfig {
            framing: Framing::Raw,
            handshake_timeout: handshake_timeout.into(),
            reconnect_interval: Duration::from_millis(10).into(),
            replay: ReplayPolicy::Drop,
            ..TcpGroupConfig::default()
        });
        net.listen_tls(group, addr, server).unwrap();
        ready_tx.send(()).unwrap();
        let mut events = Vec::new();
        let deadline = Instant::now() + TIMEOUT;
        while !events.contains(&"disconnected") && Instant::now() < deadline {
            let mut echo = Vec::new();
            net.poll_with(|event| match event {
                NetworkEvent::Accepted { .. } => events.push("accepted"),
                NetworkEvent::Message { token, payload, .. } => {
                    echo.push((token, payload.to_vec()));
                }
                NetworkEvent::Disconnected { .. } => events.push("disconnected"),
                NetworkEvent::Connected { .. } => events.push("connected"),
            });
            for (token, payload) in echo {
                assert!(net.pending_write_bytes(token).is_some());
                assert!(net.send_with(token, |out| out.extend_from_slice(&payload)));
                events.push("echoed");
            }
        }
        events
    });
    ready_rx.recv().unwrap();
    (addr, handle)
}

#[test]
fn accepted_tls_negotiates_alpn_and_echoes() {
    let (server, client) = server_config(&[b"h2"]);
    let (addr, server) = serve_echo(server, TIMEOUT);
    let mut client = Arc::unwrap_or_clone(client);
    client.alpn_protocols = vec![b"h2".to_vec()];
    let mut conn =
        rustls::ClientConnection::new(Arc::new(client), "localhost".try_into().unwrap()).unwrap();
    let mut socket = std::net::TcpStream::connect(addr).unwrap();
    socket.set_read_timeout(Some(TIMEOUT)).unwrap();
    let mut tls = rustls::Stream::new(&mut conn, &mut socket);
    tls.write_all(b"ping").unwrap();
    let mut echoed = [0; 4];
    tls.read_exact(&mut echoed).unwrap();
    assert_eq!(&echoed, b"ping");
    assert_eq!(conn.alpn_protocol(), Some(&b"h2"[..]));
    drop(socket);
    assert_eq!(server.join().unwrap(), ["accepted", "echoed", "disconnected"]);
}

#[test]
fn accepted_tls_without_alpn_is_disconnected() {
    let (server, client) = server_config(&[b"h2"]);
    let (addr, server) = serve_echo(server, TIMEOUT);
    let mut conn = rustls::ClientConnection::new(client, "localhost".try_into().unwrap()).unwrap();
    let mut socket = std::net::TcpStream::connect(addr).unwrap();
    socket.set_read_timeout(Some(TIMEOUT)).unwrap();
    let mut tls = rustls::Stream::new(&mut conn, &mut socket);
    let _ = tls.write_all(b"ping");
    let mut byte = [0; 1];
    assert!(!matches!(tls.read(&mut byte), Ok(1)));
    assert_eq!(server.join().unwrap(), ["accepted", "disconnected"]);
}

#[test]
fn stalled_accepted_handshake_reports_disconnect() {
    let (server, _) = server_config(&[]);
    let (addr, server) = serve_echo(server, Duration::from_millis(50));
    let _silent = std::net::TcpStream::connect(addr).unwrap();
    assert_eq!(server.join().unwrap(), ["accepted", "disconnected"]);
}

/// An accepted framed TLS connection releases the ciphertext it has written,
/// so a slow reader costs the server only what is still unsent.
#[test]
fn accepted_framed_tls_releases_written_bytes() {
    const QUEUED: usize = 256 * 1024;
    const TOTAL: usize = 8 * 1024 * 1024;
    let (server_config, client_config) = server_config(&[]);
    let probe = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let addr = probe.local_addr().unwrap();
    drop(probe);
    let mut net = Network::default();
    let group = net.add_group(TcpGroupConfig {
        framing: Framing::LengthPrefixed,
        replay: ReplayPolicy::Drop,
        socket_buf_size: Some(64 * 1024),
        ..TcpGroupConfig::default()
    });
    net.listen_tls(group, addr, server_config).unwrap();
    let reader = thread::spawn(move || {
        let mut conn =
            rustls::ClientConnection::new(client_config, "localhost".try_into().unwrap()).unwrap();
        let mut socket = std::net::TcpStream::connect(addr).unwrap();
        socket.set_read_timeout(Some(TIMEOUT)).unwrap();
        conn.complete_io(&mut socket).unwrap();
        let mut buf = [0; 8 * 1024];
        while matches!(socket.read(&mut buf), Ok(1..)) {
            thread::sleep(Duration::from_millis(1));
        }
    });

    let mut token = None;
    let deadline = Instant::now() + TIMEOUT;
    while token.and_then(|token| net.pending_write_bytes(token)).is_none() {
        assert!(Instant::now() < deadline, "the handshake never completed");
        net.poll_with(|event| {
            if let NetworkEvent::Accepted { token: accepted, .. } = event {
                token = Some(accepted);
            }
        });
    }
    let token = token.unwrap();

    TRACKING.with(|tracking| tracking.set(true));
    let mut sent = 0;
    while sent < TOTAL {
        assert!(Instant::now() < deadline, "sent only {sent} bytes");
        if net.queued_bytes(token) < QUEUED {
            assert!(net.send_with(token, |out| out.extend_from_slice(&[7; 1000])));
            sent += 1000;
        }
        net.poll_with(|_| {});
    }
    TRACKING.with(|tracking| tracking.set(false));
    let peak = PEAK.load(Ordering::Relaxed);
    assert!(net.disconnect(token));
    reader.join().unwrap();
    assert!(peak < (4 * QUEUED) as isize, "the server held {peak} bytes");
}
