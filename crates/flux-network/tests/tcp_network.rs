use std::{
    cell::Cell,
    io::Write,
    net::{Ipv4Addr, SocketAddr},
    thread,
    time::{Duration, Instant},
};

use flux_network::{Network, NetworkEvent, ReplayPolicy, TcpGroupConfig};

const CLIENT_HELLO: &[u8] = b"client-hello";
const SERVER_HELLO: &[u8] = b"server-hello";
const REQUEST: &[u8] = b"request-payload";
const RESPONSE: &[u8] = b"response-payload";
const BATCH_MESSAGES: [&[u8]; 3] = [b"batch-one", b"batch-two", b"batch-three"];

fn unused_addr() -> SocketAddr {
    let listener = std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let addr = listener.local_addr().unwrap();
    drop(listener);
    addr
}

fn contains(messages: &[Vec<u8>], expected: &[u8]) -> bool {
    messages.iter().any(|message| message == expected)
}

fn wait_for_accept(network: &mut Network, group: flux_network::Group) -> mio::Token {
    let mut accepted = None;
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline && accepted.is_none() {
        network.poll_with(|event| {
            if let NetworkEvent::Accepted { group: event_group, token, .. } = event {
                assert_eq!(event_group, group);
                accepted = Some(token);
            }
        });
        thread::sleep(Duration::from_millis(1));
    }
    accepted.expect("connection was not accepted")
}

fn encoded_frame(payload: &[u8]) -> Vec<u8> {
    let mut frame = Vec::with_capacity(12 + payload.len());
    frame.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    frame.extend_from_slice(&123_u64.to_le_bytes());
    frame.extend_from_slice(payload);
    frame
}

#[test]
fn groups_route_events_and_messages() {
    let addr = unused_addr();
    let mut network = Network::default();
    let server_group = network.add_group(TcpGroupConfig {
        name: "server",
        on_connect_msg: Some(SERVER_HELLO.to_vec()),
        ..TcpGroupConfig::default()
    });
    let client_group = network.add_group(TcpGroupConfig {
        name: "client",
        on_connect_msg: Some(CLIENT_HELLO.to_vec()),
        reconnect_interval: flux_timing::Duration::from_millis(1),
        ..TcpGroupConfig::default()
    });
    network.listen(server_group, addr).unwrap();
    let client_token = network.connect(client_group, addr);

    let mut server_token = None;
    let mut connected = false;
    let mut server_messages = Vec::new();
    let mut client_messages = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        network.poll_with(|event| match event {
            NetworkEvent::Accepted { group, token, .. } => {
                assert_eq!(group, server_group);
                server_token = Some(token);
            }
            NetworkEvent::Connected { group, token, .. } => {
                assert_eq!(group, client_group);
                assert_eq!(token, client_token);
                connected = true;
            }
            NetworkEvent::Message { group, payload, .. } if group == server_group => {
                server_messages.push(payload.to_vec());
            }
            NetworkEvent::Message { group, payload, .. } if group == client_group => {
                client_messages.push(payload.to_vec());
            }
            NetworkEvent::Disconnected { .. } => panic!("unexpected disconnect"),
            NetworkEvent::Message { group, .. } => panic!("message for unknown group {group:?}"),
        });
        if connected &&
            server_token.is_some() &&
            contains(&server_messages, CLIENT_HELLO) &&
            contains(&client_messages, SERVER_HELLO)
        {
            break;
        }
        thread::sleep(Duration::from_millis(1));
    }

    assert!(connected);
    assert!(contains(&server_messages, CLIENT_HELLO));
    assert!(contains(&client_messages, SERVER_HELLO));

    assert!(network.send_with(client_token, |buf| buf.extend_from_slice(REQUEST)));
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline && !contains(&server_messages, REQUEST) {
        network.poll_with(|event| {
            if let NetworkEvent::Message { group, payload, .. } = event {
                assert_eq!(group, server_group);
                server_messages.push(payload.to_vec());
            }
        });
        thread::sleep(Duration::from_millis(1));
    }
    assert!(contains(&server_messages, REQUEST));

    assert!(network.send_with(server_token.unwrap(), |buf| buf.extend_from_slice(RESPONSE)));
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline && !contains(&client_messages, RESPONSE) {
        network.poll_with(|event| {
            if let NetworkEvent::Message { group, payload, .. } = event {
                assert_eq!(group, client_group);
                client_messages.push(payload.to_vec());
            }
        });
        thread::sleep(Duration::from_millis(1));
    }
    assert!(contains(&client_messages, RESPONSE));
}

#[test]
fn batch_send_preserves_framed_messages() {
    let addr = unused_addr();
    let mut network = Network::default();
    let server_group = network.add_group(TcpGroupConfig { name: "server", ..Default::default() });
    let client_group = network.add_group(TcpGroupConfig { name: "client", ..Default::default() });
    network.listen(server_group, addr).unwrap();
    let _ = network.connect(client_group, addr);
    let server_token = wait_for_accept(&mut network, server_group);

    assert!(network.send_many_with(server_token, BATCH_MESSAGES, |buf, message| {
        buf.extend_from_slice(message);
    }));
    assert!(network.send_many_with(server_token, [RESPONSE], |buf, message| {
        buf.extend_from_slice(message);
    }));

    let mut messages = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline && messages.len() < BATCH_MESSAGES.len() + 1 {
        network.poll_with(|event| {
            if let NetworkEvent::Message { group, payload, .. } = event &&
                group == client_group
            {
                messages.push(payload.to_vec());
            }
        });
        thread::sleep(Duration::from_millis(1));
    }

    let expected = BATCH_MESSAGES.into_iter().chain([RESPONSE]);
    assert!(messages.iter().map(Vec::as_slice).eq(expected));
}

#[test]
fn payload_buffer_is_relative_to_its_own_frame() {
    let addr = unused_addr();
    let mut network = Network::default();
    let server_group = network.add_group(TcpGroupConfig { name: "server", ..Default::default() });
    let client_group = network.add_group(TcpGroupConfig { name: "client", ..Default::default() });
    network.listen(server_group, addr).unwrap();
    let _ = network.connect(client_group, addr);
    let server_token = wait_for_accept(&mut network, server_group);

    // The middle serialiser rewrites its payload from scratch. Every
    // operation must stay inside its own frame and leave the first intact.
    assert!(network.send_many_with(server_token, BATCH_MESSAGES, |buf, message| {
        buf.extend_from_slice(b"scratch");
        assert_eq!(buf.len(), b"scratch".len());
        buf.clear();
        assert!(buf.is_empty());
        buf.resize(message.len(), 0);
        buf.copy_from_slice(message);
    }));

    let mut messages = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline && messages.len() < BATCH_MESSAGES.len() {
        network.poll_with(|event| {
            if let NetworkEvent::Message { group, payload, .. } = event &&
                group == client_group
            {
                messages.push(payload.to_vec());
            }
        });
        thread::sleep(Duration::from_millis(1));
    }

    assert!(messages.iter().map(Vec::as_slice).eq(BATCH_MESSAGES));
}

#[cfg(feature = "wincode")]
#[test]
fn payload_buffer_is_a_wincode_writer() {
    let addr = unused_addr();
    let mut network = Network::default();
    let server_group = network.add_group(TcpGroupConfig { name: "server", ..Default::default() });
    let client_group = network.add_group(TcpGroupConfig { name: "client", ..Default::default() });
    network.listen(server_group, addr).unwrap();
    let _ = network.connect(client_group, addr);
    let server_token = wait_for_accept(&mut network, server_group);

    let values = [7u64, 11, 13];
    assert!(network.send_many_with(server_token, values, |buf, value| {
        wincode::serialize_into(buf, &value).unwrap();
    }));

    let mut decoded = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline && decoded.len() < values.len() {
        network.poll_with(|event| {
            if let NetworkEvent::Message { group, payload, .. } = event &&
                group == client_group
            {
                decoded.push(wincode::deserialize::<u64>(payload).unwrap());
            }
        });
        thread::sleep(Duration::from_millis(1));
    }

    assert_eq!(decoded, values);
}

#[test]
fn batch_skips_oversized_payloads_and_keeps_the_rest() {
    let addr = unused_addr();
    let mut network = Network::default();
    let server_group = network.add_group(TcpGroupConfig {
        name: "server",
        max_frame_size: 32,
        ..Default::default()
    });
    let client_group = network.add_group(TcpGroupConfig { name: "client", ..Default::default() });
    network.listen(server_group, addr).unwrap();
    let _ = network.connect(client_group, addr);
    let server_token = wait_for_accept(&mut network, server_group);

    let oversized = [7u8; 64];
    let items: [&[u8]; 3] = [b"fits-one", &oversized, b"fits-two"];
    assert!(network.send_many_with(server_token, items, |buf, item| buf.extend_from_slice(item)));

    let mut messages = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline && messages.len() < 2 {
        network.poll_with(|event| match event {
            NetworkEvent::Message { group, payload, .. } if group == client_group => {
                messages.push(payload.to_vec());
            }
            NetworkEvent::Disconnected { .. } => panic!("oversized payload disconnected the peer"),
            _ => {}
        });
        thread::sleep(Duration::from_millis(1));
    }

    let expected: [&[u8]; 2] = [b"fits-one", b"fits-two"];
    assert!(messages.iter().map(Vec::as_slice).eq(expected));
}

#[test]
fn broadcast_many_serializes_each_payload_once() {
    let addr = unused_addr();
    let mut network = Network::default();
    let server_group = network.add_group(TcpGroupConfig { name: "server", ..Default::default() });
    let client_group = network.add_group(TcpGroupConfig {
        name: "clients",
        reconnect_interval: flux_timing::Duration::from_millis(1),
        ..Default::default()
    });
    network.listen(server_group, addr).unwrap();
    let _first_client = network.connect(client_group, addr);
    let _second_client = network.connect(client_group, addr);

    let mut accepted = 0;
    let mut connected = 0;
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline && (accepted != 2 || connected != 2) {
        network.poll_with(|event| match event {
            NetworkEvent::Accepted { group, .. } => {
                assert_eq!(group, server_group);
                accepted += 1;
            }
            NetworkEvent::Connected { group, .. } => {
                assert_eq!(group, client_group);
                connected += 1;
            }
            NetworkEvent::Disconnected { .. } => panic!("unexpected disconnect"),
            NetworkEvent::Message { .. } => {}
        });
        thread::sleep(Duration::from_millis(1));
    }
    assert_eq!(accepted, 2);
    assert_eq!(connected, 2);

    let serializations = Cell::new(0);
    let recipients = network.broadcast_many_with(server_group, BATCH_MESSAGES, |buf, message| {
        serializations.set(serializations.get() + 1);
        buf.extend_from_slice(message);
    });
    assert_eq!(recipients, 2);
    assert_eq!(serializations.get(), BATCH_MESSAGES.len());

    let mut per_client = std::collections::HashMap::<mio::Token, Vec<Vec<u8>>>::new();
    let mut received = 0;
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline && received != 2 * BATCH_MESSAGES.len() {
        network.poll_with(|event| {
            if let NetworkEvent::Message { group, token, payload, .. } = event &&
                group == client_group
            {
                per_client.entry(token).or_default().push(payload.to_vec());
                received += 1;
            }
        });
        thread::sleep(Duration::from_millis(1));
    }

    assert_eq!(per_client.len(), 2);
    for messages in per_client.values() {
        assert!(messages.iter().map(Vec::as_slice).eq(BATCH_MESSAGES));
    }
}

#[test]
fn partial_header_and_payload_are_not_delivered_early() {
    let addr = unused_addr();
    let mut network = Network::default();
    let group = network.add_group(TcpGroupConfig { name: "server", ..Default::default() });
    network.listen(group, addr).unwrap();

    let mut peer = std::net::TcpStream::connect(addr).unwrap();
    let token = wait_for_accept(&mut network, group);
    let frame = encoded_frame(REQUEST);
    let mut messages = Vec::new();

    for chunk in [&frame[..3], &frame[3..12], &frame[12..frame.len() - 1]] {
        peer.write_all(chunk).unwrap();
        for _ in 0..5 {
            network.poll_with(|event| match event {
                NetworkEvent::Message { payload, .. } => messages.push(payload.to_vec()),
                NetworkEvent::Disconnected { .. } => panic!("peer disconnected unexpectedly"),
                _ => {}
            });
            thread::sleep(Duration::from_millis(1));
        }
        assert!(messages.is_empty());
    }

    peer.write_all(&frame[frame.len() - 1..]).unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline && messages.is_empty() {
        network.poll_with(|event| {
            if let NetworkEvent::Message { token: event_token, payload, .. } = event {
                assert_eq!(event_token, token);
                messages.push(payload.to_vec());
            }
        });
        thread::sleep(Duration::from_millis(1));
    }
    assert_eq!(messages, [REQUEST]);
}

#[test]
fn oversized_frame_disconnects_the_peer() {
    let addr = unused_addr();
    let mut network = Network::default();
    let group = network.add_group(TcpGroupConfig {
        name: "server",
        max_frame_size: 32,
        ..Default::default()
    });
    network.listen(group, addr).unwrap();

    let mut peer = std::net::TcpStream::connect(addr).unwrap();
    let token = wait_for_accept(&mut network, group);
    let mut header = Vec::with_capacity(12);
    header.extend_from_slice(&33_u32.to_le_bytes());
    header.extend_from_slice(&123_u64.to_le_bytes());
    peer.write_all(&header).unwrap();

    let mut disconnected = false;
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline && !disconnected {
        network.poll_with(|event| match event {
            NetworkEvent::Disconnected { token: event_token, .. } => {
                assert_eq!(event_token, token);
                disconnected = true;
            }
            NetworkEvent::Message { .. } => panic!("oversized frame was delivered"),
            _ => {}
        });
        thread::sleep(Duration::from_millis(1));
    }
    assert!(disconnected);
}

#[test]
fn receive_limit_leaves_sends_at_max_frame_size() {
    let addr = unused_addr();
    let mut network = Network::default();
    let server_group = network.add_group(TcpGroupConfig { name: "server", ..Default::default() });
    network.set_max_recv_frame_size(server_group, 32);
    let client_group = network.add_group(TcpGroupConfig { name: "client", ..Default::default() });
    network.listen(server_group, addr).unwrap();
    let client_token = network.connect(client_group, addr);
    let server_token = wait_for_accept(&mut network, server_group);

    assert!(network.send_with(server_token, |buf| buf.extend_from_slice(&[7; 64])));
    let messages = collect_messages(&mut network, 1);
    assert_eq!(messages, [(client_token, vec![7; 64])]);

    assert!(network.send_with(client_token, |buf| buf.extend_from_slice(&[7; 33])));
    let mut disconnected = false;
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline && !disconnected {
        network.poll_with(|event| match event {
            NetworkEvent::Disconnected { group, token, .. } if group == server_group => {
                assert_eq!(token, server_token);
                disconnected = true;
            }
            NetworkEvent::Message { group, .. } if group == server_group => {
                panic!("frame over the receive limit was delivered")
            }
            _ => {}
        });
        thread::sleep(Duration::from_millis(1));
    }
    assert!(disconnected);
}

#[test]
fn hard_backlog_limit_disconnects_the_peer() {
    let addr = unused_addr();
    let mut network = Network::default();
    let server_group = network.add_group(TcpGroupConfig { name: "server", ..Default::default() });
    let client_group = network.add_group(TcpGroupConfig {
        name: "client",
        socket_buf_size: Some(1024),
        backlog_warn_bytes: None,
        max_backlog_bytes: Some(1),
        max_frame_size: 2 * 1024 * 1024,
        ..Default::default()
    });
    network.listen(server_group, addr).unwrap();
    let client_token = network.connect(client_group, addr);

    let mut connected = false;
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline && !connected {
        network.poll_with(|event| {
            if let NetworkEvent::Connected { group, token, .. } = event {
                assert_eq!(group, client_group);
                assert_eq!(token, client_token);
                connected = true;
            }
        });
        thread::sleep(Duration::from_millis(1));
    }
    assert!(connected);

    assert!(!network.send_with(client_token, |buffer| buffer.resize(1024 * 1024, 7)));

    let mut disconnected = false;
    network.poll_with(|event| {
        if let NetworkEvent::Disconnected { group, token, .. } = event &&
            group == client_group
        {
            assert_eq!(token, client_token);
            disconnected = true;
        }
    });
    assert!(disconnected);
}

#[test]
fn broadcast_serializes_once_for_multiple_connections() {
    let addr = unused_addr();
    let mut network = Network::default();
    let server_group = network.add_group(TcpGroupConfig { name: "server", ..Default::default() });
    let client_group = network.add_group(TcpGroupConfig {
        name: "clients",
        reconnect_interval: flux_timing::Duration::from_millis(1),
        ..Default::default()
    });
    network.listen(server_group, addr).unwrap();
    let _first_client = network.connect(client_group, addr);
    let _second_client = network.connect(client_group, addr);

    let mut accepted = 0;
    let mut connected = 0;
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline && (accepted != 2 || connected != 2) {
        network.poll_with(|event| match event {
            NetworkEvent::Accepted { group, .. } => {
                assert_eq!(group, server_group);
                accepted += 1;
            }
            NetworkEvent::Connected { group, .. } => {
                assert_eq!(group, client_group);
                connected += 1;
            }
            NetworkEvent::Disconnected { .. } => panic!("unexpected disconnect"),
            NetworkEvent::Message { .. } => {}
        });
        thread::sleep(Duration::from_millis(1));
    }
    assert_eq!(accepted, 2);
    assert_eq!(connected, 2);

    let serializations = Cell::new(0);
    let recipients = network.broadcast_with(server_group, |buf| {
        serializations.set(serializations.get() + 1);
        buf.extend_from_slice(RESPONSE);
    });
    assert_eq!(recipients, 2);
    assert_eq!(serializations.get(), 1);

    let mut received = 0;
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline && received != 2 {
        network.poll_with(|event| {
            if let NetworkEvent::Message { group, payload, .. } = event {
                assert_eq!(group, client_group);
                assert_eq!(payload, RESPONSE);
                received += 1;
            }
        });
        thread::sleep(Duration::from_millis(1));
    }
    assert_eq!(received, 2);
}

#[test]
fn disconnected_messages_are_dropped_and_token_survives_reconnect() {
    let addr = unused_addr();
    let mut network = Network::default();
    let server_group = network.add_group(TcpGroupConfig { name: "server", ..Default::default() });
    let client_group = network.add_group(TcpGroupConfig {
        name: "client",
        reconnect_interval: flux_timing::Duration::from_millis(1),
        replay: ReplayPolicy::Drop,
        ..Default::default()
    });
    network.listen(server_group, addr).unwrap();
    let client_token = network.connect(client_group, addr);

    let mut server_token = None;
    let mut connected = false;
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline && (server_token.is_none() || !connected) {
        network.poll_with(|event| match event {
            NetworkEvent::Accepted { token, .. } => server_token = Some(token),
            NetworkEvent::Connected { token, .. } => {
                assert_eq!(token, client_token);
                connected = true;
            }
            _ => {}
        });
        thread::sleep(Duration::from_millis(1));
    }
    assert!(network.disconnect(server_token.unwrap()));

    let mut client_disconnected = false;
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline && !client_disconnected {
        network.poll_with(|event| {
            if let NetworkEvent::Disconnected { group, token, .. } = event &&
                group == client_group
            {
                assert_eq!(token, client_token);
                client_disconnected = true;
            }
        });
        thread::sleep(Duration::from_millis(1));
    }
    assert!(client_disconnected);

    let serialization_called = Cell::new(false);
    assert!(!network.send_with(client_token, |buf| {
        serialization_called.set(true);
        buf.extend_from_slice(REQUEST);
    }));
    assert!(!serialization_called.get());

    let mut reconnected = false;
    let mut new_server_token = None;
    let mut server_messages = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline && (!reconnected || new_server_token.is_none()) {
        network.poll_with(|event| match event {
            NetworkEvent::Accepted { group, token, .. } if group == server_group => {
                new_server_token = Some(token);
            }
            NetworkEvent::Connected { group, token, .. } if group == client_group => {
                assert_eq!(token, client_token);
                reconnected = true;
            }
            NetworkEvent::Message { group, payload, .. } if group == server_group => {
                server_messages.push(payload.to_vec());
            }
            _ => {}
        });
        thread::sleep(Duration::from_millis(1));
    }
    assert!(reconnected);
    assert!(server_messages.is_empty());

    assert!(network.send_with(client_token, |buf| buf.extend_from_slice(RESPONSE)));
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline && !contains(&server_messages, RESPONSE) {
        network.poll_with(|event| {
            if let NetworkEvent::Message { group, payload, .. } = event &&
                group == server_group
            {
                server_messages.push(payload.to_vec());
            }
        });
        thread::sleep(Duration::from_millis(1));
    }
    assert!(contains(&server_messages, RESPONSE));
}

#[test]
fn framed_and_aligned_receivers_interoperate() {
    let addr = unused_addr();
    let mut network = Network::default();
    let server_group = network.add_group(TcpGroupConfig {
        name: "network-server",
        on_connect_msg: Some(SERVER_HELLO.to_vec()),
        ..Default::default()
    });
    network.listen(server_group, addr).unwrap();

    let mut connector = Network::default();
    let connector_group = connector.add_group(TcpGroupConfig {
        aligned_payloads: true,
        replay: ReplayPolicy::Replay,
        ..Default::default()
    });
    let connector_token = connector.connect(connector_group, addr);
    connector.send_with(connector_token, |buf| {
        buf.extend_from_slice(REQUEST);
    });

    let mut network_token = None;
    let mut network_messages = Vec::new();
    let mut connector_messages = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline &&
        (!contains(&network_messages, REQUEST) || !contains(&connector_messages, SERVER_HELLO))
    {
        network.poll_with(|event| match event {
            NetworkEvent::Accepted { token, .. } => network_token = Some(token),
            NetworkEvent::Message { payload, .. } => network_messages.push(payload.to_vec()),
            NetworkEvent::Disconnected { .. } => panic!("network disconnected unexpectedly"),
            NetworkEvent::Connected { .. } => unreachable!(),
        });
        connector.poll_with(|event| {
            if let NetworkEvent::Message { payload, .. } = event {
                connector_messages.push(payload.to_vec());
            }
        });
        thread::sleep(Duration::from_millis(1));
    }
    assert!(contains(&network_messages, REQUEST));
    assert!(contains(&connector_messages, SERVER_HELLO));

    assert!(network.send_with(network_token.unwrap(), |buf| buf.extend_from_slice(RESPONSE)));
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline && !contains(&connector_messages, RESPONSE) {
        network.poll_with(|_| {});
        connector.poll_with(|event| {
            if let NetworkEvent::Message { payload, .. } = event {
                connector_messages.push(payload.to_vec());
            }
        });
        thread::sleep(Duration::from_millis(1));
    }
    assert!(contains(&connector_messages, RESPONSE));
}

#[test]
fn aligned_listener_interoperates_with_buffered_client() {
    let addr = unused_addr();
    let mut connector = Network::default();
    let connector_group = connector.add_group(TcpGroupConfig {
        aligned_payloads: true,
        replay: ReplayPolicy::Replay,
        on_connect_msg: Some(SERVER_HELLO.to_vec()),
        ..Default::default()
    });
    connector.listen(connector_group, addr).expect("connector failed to listen");

    let mut network = Network::default();
    let client_group = network.add_group(TcpGroupConfig {
        name: "network-client",
        on_connect_msg: Some(CLIENT_HELLO.to_vec()),
        reconnect_interval: flux_timing::Duration::from_millis(1),
        ..Default::default()
    });
    let client_token = network.connect(client_group, addr);

    let mut connector_token = None;
    let mut connector_messages = Vec::new();
    let mut network_messages = Vec::new();
    let mut connected = false;
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline &&
        (!connected ||
            !contains(&connector_messages, CLIENT_HELLO) ||
            !contains(&network_messages, SERVER_HELLO))
    {
        connector.poll_with(|event| match event {
            NetworkEvent::Accepted { token: stream, .. } => connector_token = Some(stream),
            NetworkEvent::Message { payload, .. } => connector_messages.push(payload.to_vec()),
            NetworkEvent::Disconnected { .. } => panic!("connector disconnected unexpectedly"),
            NetworkEvent::Connected { .. } => unreachable!(),
        });
        network.poll_with(|event| match event {
            NetworkEvent::Connected { token, .. } => {
                assert_eq!(token, client_token);
                connected = true;
            }
            NetworkEvent::Message { payload, .. } => network_messages.push(payload.to_vec()),
            NetworkEvent::Disconnected { .. } => panic!("network disconnected unexpectedly"),
            NetworkEvent::Accepted { .. } => unreachable!(),
        });
        thread::sleep(Duration::from_millis(1));
    }
    assert!(connected);
    assert!(contains(&connector_messages, CLIENT_HELLO));
    assert!(contains(&network_messages, SERVER_HELLO));

    assert!(network.send_with(client_token, |buf| buf.extend_from_slice(REQUEST)));
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline && !contains(&connector_messages, REQUEST) {
        connector.poll_with(|event| {
            if let NetworkEvent::Message { payload, .. } = event {
                connector_messages.push(payload.to_vec());
            }
        });
        network.poll_with(|_| {});
        thread::sleep(Duration::from_millis(1));
    }
    assert!(contains(&connector_messages, REQUEST));

    connector.send_with(connector_token.unwrap(), |buf| {
        buf.extend_from_slice(RESPONSE);
    });
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline && !contains(&network_messages, RESPONSE) {
        connector.poll_with(|_| {});
        network.poll_with(|event| {
            if let NetworkEvent::Message { payload, .. } = event {
                network_messages.push(payload.to_vec());
            }
        });
        thread::sleep(Duration::from_millis(1));
    }
    assert!(contains(&network_messages, RESPONSE));
}

/// Polls until `want` messages arrive, returning `(token, payload)` in order.
fn collect_messages(network: &mut Network, want: usize) -> Vec<(mio::Token, Vec<u8>)> {
    let mut messages = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline && messages.len() < want {
        network.poll_with(|event| {
            if let NetworkEvent::Message { token, payload, .. } = event {
                messages.push((token, payload.to_vec()));
            }
        });
        thread::sleep(Duration::from_micros(200));
    }
    messages
}

fn server(max_frame_size: usize) -> (Network, flux_network::Group, SocketAddr) {
    let addr = unused_addr();
    let mut network = Network::default();
    let group =
        network.add_group(TcpGroupConfig { name: "server", max_frame_size, ..Default::default() });
    network.listen(group, addr).unwrap();
    (network, group, addr)
}

#[test]
fn burst_of_frames_is_delivered_in_order() {
    let (mut network, group, addr) = server(64 * 1024);
    let mut peer = std::net::TcpStream::connect(addr).unwrap();
    let _ = wait_for_accept(&mut network, group);

    // Varied sizes, so frames straddle read boundaries.
    let expected: Vec<Vec<u8>> =
        (0..500).map(|i| format!("frame-{i}-{}", "x".repeat(i % 97)).into_bytes()).collect();
    let stream: Vec<u8> = expected.iter().flat_map(|payload| encoded_frame(payload)).collect();
    let writer = thread::spawn(move || peer.write_all(&stream).unwrap());

    let messages = collect_messages(&mut network, expected.len());
    writer.join().unwrap();
    assert!(messages.iter().map(|(_, payload)| payload).eq(expected.iter()));
}

#[test]
fn keepalive_frames_are_not_delivered() {
    let (mut network, group, addr) = server(64 * 1024);
    let mut peer = std::net::TcpStream::connect(addr).unwrap();
    let _ = wait_for_accept(&mut network, group);

    let stream = [&b""[..], REQUEST, b"", b"", RESPONSE]
        .into_iter()
        .flat_map(encoded_frame)
        .collect::<Vec<_>>();
    peer.write_all(&stream).unwrap();

    let messages = collect_messages(&mut network, 2);
    assert!(messages.iter().map(|(_, payload)| payload.as_slice()).eq([REQUEST, RESPONSE]));
}

#[test]
fn frame_larger_than_initial_read_buffer_is_delivered() {
    let (mut network, group, addr) = server(4 * 1024 * 1024);
    let mut peer = std::net::TcpStream::connect(addr).unwrap();
    let _ = wait_for_accept(&mut network, group);

    let big: Vec<u8> = (0..300_000u32).map(|i| (i % 251) as u8).collect();
    let frame = encoded_frame(&big);
    let writer = thread::spawn(move || peer.write_all(&frame).unwrap());

    let messages = collect_messages(&mut network, 1);
    writer.join().unwrap();
    assert_eq!(messages.len(), 1);
    assert_eq!(messages[0].1, big);
}

/// Each connection buffers its own read-ahead: two peers interleaved mid-frame
/// must not corrupt each other.
#[test]
fn connections_do_not_share_read_ahead() {
    let (mut network, group, addr) = server(64 * 1024);
    let mut left = std::net::TcpStream::connect(addr).unwrap();
    let left_token = wait_for_accept(&mut network, group);
    let mut right = std::net::TcpStream::connect(addr).unwrap();
    let right_token = wait_for_accept(&mut network, group);

    let (mut expected_left, mut expected_right) = (Vec::new(), Vec::new());
    let mut messages = Vec::new();
    for round in 0..40 {
        let l = format!("left-{round}-{}", "L".repeat(round % 31)).into_bytes();
        let r = format!("right-{round}-{}", "R".repeat((round * 7) % 53)).into_bytes();
        let (lf, rf) = (encoded_frame(&l), encoded_frame(&r));
        expected_left.push(l);
        expected_right.push(r);

        // Poll while the left peer holds a partial frame.
        left.write_all(&lf[..lf.len() / 2]).unwrap();
        right.write_all(&rf).unwrap();
        messages.extend(collect_messages(&mut network, 1));
        left.write_all(&lf[lf.len() / 2..]).unwrap();
        messages.extend(collect_messages(&mut network, 1));
    }

    let from = |token| -> Vec<Vec<u8>> {
        messages.iter().filter(|(t, _)| *t == token).map(|(_, p)| p.clone()).collect()
    };
    assert_eq!(from(left_token), expected_left);
    assert_eq!(from(right_token), expected_right);
}

#[test]
fn connect_from_binds_source_ip_across_reconnects() {
    let addr = unused_addr();
    let local_ip = std::net::IpAddr::V4(Ipv4Addr::new(127, 0, 0, 2));
    let mut network = Network::default();
    let server_group =
        network.add_group(TcpGroupConfig { name: "server", ..TcpGroupConfig::default() });
    let client_group = network.add_group(TcpGroupConfig {
        name: "client",
        reconnect_interval: flux_timing::Duration::from_millis(10),
        ..TcpGroupConfig::default()
    });
    network.listen(server_group, addr).unwrap();
    let _client = network.connect_from(client_group, addr, local_ip);

    let mut accepted = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline && accepted.len() < 2 {
        let mut drop_token = None;
        network.poll_with(|event| {
            if let NetworkEvent::Accepted { token, peer_addr, .. } = event {
                accepted.push(peer_addr.ip());
                drop_token = Some(token);
            }
        });
        if let Some(token) = drop_token &&
            accepted.len() == 1
        {
            network.disconnect(token);
        }
        thread::sleep(Duration::from_millis(1));
    }
    assert_eq!(accepted, [local_ip, local_ip]);
}

/// Readiness is edge-triggered, so connections left queued at the per-pass
/// limit get no new event; later polls must still accept them.
#[test]
fn accept_limit_defers_queued_connections_to_later_polls() {
    let addr = unused_addr();
    let mut network = Network::default();
    let group = network.add_group(TcpGroupConfig {
        name: "server",
        max_accepts_per_poll: Some(2),
        ..Default::default()
    });
    network.listen(group, addr).unwrap();
    let peers: Vec<_> = (0..5).map(|_| std::net::TcpStream::connect(addr).unwrap()).collect();

    let mut per_poll = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline && per_poll.iter().sum::<usize>() < peers.len() {
        let mut accepted = 0;
        network.poll_with(|event| {
            if let NetworkEvent::Accepted { .. } = event {
                accepted += 1;
            }
        });
        per_poll.push(accepted);
    }
    assert_eq!(per_poll.iter().sum::<usize>(), peers.len());
    assert!(per_poll.iter().all(|&accepted| accepted <= 2), "{per_poll:?}");
}

#[cfg(target_os = "linux")]
#[test]
fn tcp_congestion_get_and_set() {
    let (mut network, group, addr) = server(64 * 1024);
    let _peer = std::net::TcpStream::connect(addr).unwrap();
    let token = wait_for_accept(&mut network, group);

    let initial = network.tcp_congestion(token).unwrap();
    assert!(!initial.is_empty());

    let target = if initial == "reno" { "cubic" } else { "reno" };
    network.set_tcp_congestion(token, target).unwrap();
    assert_eq!(network.tcp_congestion(token).unwrap(), target);
    network.set_tcp_congestion(token, &initial).unwrap();
    assert_eq!(network.tcp_congestion(token).unwrap(), initial);

    assert_eq!(
        network.set_tcp_congestion(token, "").unwrap_err().kind(),
        std::io::ErrorKind::InvalidInput
    );
    assert_eq!(
        network.set_tcp_congestion(token, "0123456789abcdef").unwrap_err().kind(),
        std::io::ErrorKind::InvalidInput
    );

    network.disconnect(token);
    assert_eq!(network.tcp_congestion(token).unwrap_err().kind(), std::io::ErrorKind::NotFound);
}
