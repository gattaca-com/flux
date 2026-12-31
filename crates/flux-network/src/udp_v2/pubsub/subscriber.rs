use std::net::SocketAddr;

use flux_timing::{Duration, Instant, Nanos};
use flux_utils::DCache;
use mio::{Registry, Token, event::Event as MioEvent};
use tracing::{debug, error, warn};

use super::wire::{self, ACK_HEADER, Datagram, HELLO_SIZE};
use crate::{
    network::{Event, Group, RxPayload, Tokens, UdpGroupConfigV2},
    udp_v2::{
        SendOutcome, Socket, deliver_message, deliver_on_connect,
        inbound::Inbound,
        new_session, recv_all, send_datagram,
        sys::RecvBatch,
        telemetry::{PeerId, Telemetry},
        unspecified,
        wire::Packet,
    },
};

struct Subscription {
    addr: SocketAddr,
    /// Its token is the subscription's.
    socket: Socket,
    reliable: bool,
    heartbeat_interval: Duration,
    peer_timeout: Duration,
    initial_rto: Duration,
    max_rto: Duration,
    connected: bool,
    session: u32,
    publisher: Option<u32>,
    inbound: Inbound,
    last_send: Instant,
    /// Last packet or ping from its publisher.
    last_recv: Instant,
    hello_due: Instant,
    hello_backoff: u8,
    ack_due: bool,
    /// The ts of a ping not yet answered, 0 if none.
    echo_ts: u64,
    id: PeerId,
    ctrl: Vec<u8>,
}

impl Subscription {
    fn new(addr: SocketAddr, socket: Socket, config: &UdpGroupConfigV2) -> Self {
        let udp = config.udp;
        let inbound = Inbound::new(
            udp.recv_window,
            udp.max_datagram_size,
            ACK_HEADER,
            udp.max_message_size,
            !udp.reliable,
        );
        let on_connect_len = config.on_connect_msg.as_ref().map_or(0, Vec::len);
        let ctrl_len = (ACK_HEADER + inbound.bitmap_capacity()).max(HELLO_SIZE + on_connect_len);
        let token = socket.token;
        Self {
            addr,
            socket,
            reliable: udp.reliable,
            heartbeat_interval: udp.heartbeat_interval,
            peer_timeout: config.peer_timeout,
            initial_rto: udp.initial_rto,
            max_rto: udp.max_rto,
            connected: false,
            session: new_session(token.0),
            publisher: None,
            inbound,
            last_send: Instant::now(),
            last_recv: Instant::ZERO,
            hello_due: Instant::ZERO,
            hello_backoff: 0,
            ack_due: false,
            echo_ts: 0,
            id: PeerId::new(token, addr),
            ctrl: vec![0; ctrl_len],
        }
    }

    #[inline]
    fn token(&self) -> Token {
        self.socket.token
    }

    fn reset(&mut self) {
        self.connected = false;
        self.publisher = None;
        self.session = new_session(self.token().0);
        self.hello_due = Instant::ZERO;
        self.hello_backoff = 0;
        self.ack_due = false;
        self.echo_ts = 0;
    }

    fn send_hello(&mut self, msg: &[u8], now: Instant) -> SendOutcome {
        let n = wire::hello(&mut self.ctrl, self.session, msg);
        self.last_send = now;
        let outcome = send_datagram(&self.socket.udp, self.addr, &self.ctrl[..n]);
        // Not sent: retried on the next tick.
        if outcome == SendOutcome::Done {
            let interval = (self.initial_rto.0 << self.hello_backoff.min(6)).min(self.max_rto.0);
            self.hello_due = now + Duration(interval);
            self.hello_backoff = self.hello_backoff.saturating_add(1);
        }
        outcome
    }

    fn on_hello_ack(&mut self, publisher: u32, subscriber: u32, join: u64, now: Instant) -> bool {
        if self.connected || subscriber != self.session {
            return false;
        }
        self.publisher = Some(publisher);
        self.last_recv = now;
        self.inbound.reset(join);
        self.connected = true;
        self.hello_backoff = 0;
        true
    }

    #[inline]
    fn lost(&self, subscriber: u32, publisher: Option<u32>) -> bool {
        subscriber == self.session &&
            publisher.is_none_or(|s| self.connected && self.publisher != Some(s))
    }

    fn on_packet(
        &mut self,
        packet: Packet<'_>,
        now: Instant,
        telemetry: &mut Telemetry,
        deliver: &mut dyn FnMut(&[u8], Nanos),
    ) {
        if !self.connected || self.publisher != Some(packet.session) {
            return;
        }
        self.last_recv = now;
        let id = self.id;
        let received = self.inbound.receive(packet, &mut |bytes, send_ts| {
            telemetry.latency(id, Nanos(send_ts));
            deliver(bytes, Nanos(send_ts));
        });
        match received {
            Ok(()) => self.ack_due |= self.reliable,
            Err(why) => debug!(%self.addr, ?why, seq = packet.seq, "udp packet refused"),
        }
    }

    fn on_ping(&mut self, publisher: u32, ts: u64, now: Instant) {
        if !self.connected || self.publisher != Some(publisher) {
            return;
        }
        self.last_recv = now;
        self.echo_ts = ts;
        self.ack_due = true;
    }

    fn timed_out(&self, now: Instant) -> bool {
        self.connected && now.saturating_sub(self.last_recv) >= self.peer_timeout
    }

    fn send_ack(&mut self, now: Instant) -> SendOutcome {
        let Some(publisher) = self.publisher else { return SendOutcome::Done };
        let n_bits = self.inbound.ack_bits();
        let header: &mut [u8; ACK_HEADER] = (&mut self.ctrl[..ACK_HEADER]).try_into().unwrap();
        wire::ack_header(header, publisher, self.session, self.inbound.ack_next(), self.echo_ts);
        let n = self.inbound.write_bitmap(n_bits, &mut self.ctrl[ACK_HEADER..]);
        self.last_send = now;
        let outcome = send_datagram(&self.socket.udp, self.addr, &self.ctrl[..ACK_HEADER + n]);
        self.ack_due = outcome == SendOutcome::WouldBlock;
        if outcome == SendOutcome::Done {
            self.echo_ts = 0;
        }
        outcome
    }

    fn tick(&mut self, msg: &[u8], now: Instant) -> SendOutcome {
        if !self.connected {
            if now >= self.hello_due {
                return self.send_hello(msg, now);
            }
            return SendOutcome::Done;
        }
        // The publisher pings, so the subscriber only speaks up once two are
        // missed: a restarted publisher answers that ack with a reset.
        let quiet = now.saturating_sub(self.last_recv) >= self.heartbeat_interval * 2 &&
            now.saturating_sub(self.last_send) >= self.heartbeat_interval;
        if self.ack_due || quiet {
            return self.send_ack(now);
        }
        SendOutcome::Done
    }
}

pub(super) struct SubscriberState {
    config: UdpGroupConfigV2,
    group: Group,
    subscriptions: Vec<Subscription>,
    unsubscribed: Vec<(Token, SocketAddr)>,
    telemetry: Telemetry,
    next_tick: Instant,
}

impl SubscriberState {
    pub(super) fn new(config: UdpGroupConfigV2, group: Group) -> Self {
        crate::udp_v2::validate_group(&config, HELLO_SIZE);
        Self {
            telemetry: Telemetry::new(config.telemetry, config.name),
            config,
            group,
            subscriptions: Vec::new(),
            unsubscribed: Vec::new(),
            next_tick: Instant::ZERO,
        }
    }

    pub(super) fn close_all(&mut self, registry: &Registry) {
        for subscription in &mut self.subscriptions {
            subscription.socket.close(registry);
        }
    }

    pub(super) fn is_empty(&self) -> bool {
        self.subscriptions.is_empty()
    }

    pub(super) fn last_recv(&self, token: Token) -> Option<Instant> {
        self.subscriptions.iter().find(|s| s.token() == token && s.connected).map(|s| s.last_recv)
    }

    /// A token whose socket couldn't open is returned retired, like a
    /// two-way connection's.
    pub(super) fn subscribe(
        &mut self,
        registry: &Registry,
        addr: SocketAddr,
        tokens: &mut Tokens,
    ) -> Token {
        let token = tokens.allocate(self.group);
        let socket = match Socket::open(
            registry,
            unspecified(addr),
            token,
            None,
            self.config.socket_buf_size,
        ) {
            Ok(socket) => socket,
            Err(err) => {
                error!(?err, %addr, ?token, "couldn't open udp socket");
                tokens.retire(token);
                return token;
            }
        };
        let mut subscription = Subscription::new(addr, socket, &self.config);
        let msg = self.config.on_connect_msg.as_deref().unwrap_or_default();
        subscription.send_hello(msg, Instant::now());
        self.subscriptions.push(subscription);
        token
    }

    /// Subscriptions waiting for their publisher to answer.
    pub(super) fn waiting(&self) -> impl Iterator<Item = Token> + '_ {
        self.subscriptions.iter().filter(|s| !s.connected).map(Subscription::token)
    }

    /// Sends the waiting subscriptions' hellos on the next tick, skipping
    /// their backoff.
    pub(super) fn retry_now(&mut self) {
        for subscription in self.subscriptions.iter_mut().filter(|s| !s.connected) {
            subscription.hello_due = Instant::ZERO;
            subscription.hello_backoff = 0;
        }
        self.next_tick = Instant::ZERO;
    }

    pub(super) fn resubscribe_all(&mut self) {
        let now = Instant::now();
        for i in 0..self.subscriptions.len() {
            self.restart(i, now);
        }
    }

    fn restart(&mut self, i: usize, now: Instant) {
        let subscription = &mut self.subscriptions[i];
        if subscription.connected {
            self.unsubscribed.push((subscription.token(), subscription.addr));
        }
        subscription.reset();
        let msg = self.config.on_connect_msg.as_deref().unwrap_or_default();
        subscription.send_hello(msg, now);
    }

    pub(super) fn resubscribe(&mut self, token: Token) -> bool {
        let Some(i) = self.subscriptions.iter().position(|s| s.token() == token) else {
            return false;
        };
        self.restart(i, Instant::now());
        true
    }

    pub(super) fn unsubscribe(&mut self, registry: &Registry, token: Token) -> bool {
        let Some(i) = self.subscriptions.iter().position(|s| s.token() == token) else {
            return false;
        };
        self.subscriptions.swap_remove(i).socket.close(registry);
        self.unsubscribed.retain(|(t, _)| *t != token);
        true
    }

    fn tick(&mut self, registry: &Registry, now: Instant) {
        for i in 0..self.subscriptions.len() {
            if self.subscriptions[i].timed_out(now) {
                warn!(addr = %self.subscriptions[i].addr, "udp publisher timed out, resubscribing");
                self.restart(i, now);
                continue;
            }
            let msg = self.config.on_connect_msg.as_deref().unwrap_or_default();
            let subscription = &mut self.subscriptions[i];
            if subscription.tick(msg, now) == SendOutcome::WouldBlock {
                subscription.socket.arm_writable(registry);
            }
        }
    }

    fn on_datagram<F>(
        &mut self,
        i: usize,
        bytes: &[u8],
        from: SocketAddr,
        now: Instant,
        dcache: Option<&DCache>,
        deliver: &mut F,
    ) where
        F: for<'a> FnMut(Event<RxPayload<'a>>),
    {
        let Some(datagram) = wire::decode(bytes) else { return };
        if self.subscriptions[i].addr != from {
            return;
        }
        let group = self.group;
        let token = self.subscriptions[i].token();
        match datagram {
            Datagram::Packet(packet) => {
                self.subscriptions[i].on_packet(
                    packet,
                    now,
                    &mut self.telemetry,
                    &mut |bytes, send_ts| {
                        deliver_message(bytes, send_ts, dcache, &mut |payload, send_ts| {
                            deliver(Event::Message { group, token, payload, send_ts });
                        });
                    },
                );
            }
            Datagram::HelloAck { publisher, subscriber, join, msg } => {
                if !crate::udp_v2::on_connect_fits(&self.config, msg, from) {
                    return;
                }
                if self.subscriptions[i].lost(subscriber, Some(publisher)) {
                    warn!(addr = %from, "udp publisher lost our subscription, resubscribing");
                    self.restart(i, now);
                } else if self.subscriptions[i].on_hello_ack(publisher, subscriber, join, now) {
                    // A resubscribe can complete before post_poll drains the old unsubscribe.
                    self.drain_unsubscribed(deliver);
                    debug!(addr = %from, "udp subscribed");
                    deliver(Event::Connected { group, token, peer_addr: from });
                    deliver_on_connect(group, token, msg, dcache, deliver);
                }
            }
            Datagram::Reset { subscriber } => {
                if self.subscriptions[i].lost(subscriber, None) {
                    warn!(addr = %from, "udp publisher lost our subscription, resubscribing");
                    self.restart(i, now);
                }
            }
            Datagram::Ping { publisher, ts } => self.subscriptions[i].on_ping(publisher, ts, now),
            Datagram::Ack { .. } | Datagram::Hello { .. } => {}
        }
    }

    pub(super) fn handle_event<F>(
        &mut self,
        recv: &mut RecvBatch,
        registry: &Registry,
        event: &MioEvent,
        dcache: Option<&DCache>,
        deliver: &mut F,
    ) where
        F: for<'a> FnMut(Event<RxPayload<'a>>),
    {
        let Some(i) = self.subscriptions.iter().position(|s| s.token() == event.token()) else {
            return;
        };
        let now = Instant::now();
        if event.is_readable() {
            let fd = self.subscriptions[i].socket.fd();
            recv_all(fd, recv, |bytes, from| {
                self.on_datagram(i, bytes, from, now, dcache, deliver);
            });
        }
        let subscription = &mut self.subscriptions[i];
        if event.is_writable() {
            subscription.socket.on_writable();
        }
        if subscription.ack_due && subscription.send_ack(now) == SendOutcome::WouldBlock {
            subscription.socket.arm_writable(registry);
        }
        if event.is_writable() {
            subscription.socket.disarm(registry);
        }
    }

    pub(super) fn tick_interval(&self) -> Duration {
        self.config.udp.min_rto / 2
    }

    fn drain_unsubscribed<F>(&mut self, deliver: &mut F) -> bool
    where
        F: for<'a> FnMut(Event<RxPayload<'a>>),
    {
        let had = !self.unsubscribed.is_empty();
        let group = self.group;
        for (token, peer_addr) in self.unsubscribed.drain(..) {
            deliver(Event::Disconnected { group, token, peer_addr });
        }
        had
    }

    pub(super) fn pre_poll<F>(&mut self, registry: &Registry, deliver: &mut F) -> bool
    where
        F: for<'a> FnMut(Event<RxPayload<'a>>),
    {
        let work = self.drain_unsubscribed(deliver);
        let now = Instant::now();
        if now >= self.next_tick {
            self.next_tick = now + self.tick_interval();
            self.tick(registry, now);
        }
        work
    }

    pub(super) fn post_poll<F>(&mut self, deliver: &mut F) -> bool
    where
        F: for<'a> FnMut(Event<RxPayload<'a>>),
    {
        self.drain_unsubscribed(deliver)
    }
}
