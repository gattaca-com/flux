//! Poll-driven `Postgres` client over a caller-owned TCP network, sharing
//! one poll with the tile's other traffic.
//!
//! Requests queue inside the client; [`Postgres::connect`] opens the pool,
//! [`Postgres::on_event`], called from the network's event handler, tracks
//! the pooled connections, and [`Postgres::drive`] sends queued requests on
//! idle ones and delivers one outcome per id. A full queue refuses the new
//! request instead of failing queued ones; queued requests wait out pool
//! outages.
//!
//! Authentication covers trust, cleartext, and SCRAM-SHA-256; anything
//! else fails the connection without an outcome. With the `tls` feature,
//! [`Postgres::with_ssl_mode`] negotiates TLS on each connection before
//! startup.

pub mod copybinary;
pub mod copytext;
mod scram;
#[cfg(feature = "tls")]
mod tls;

#[cfg(feature = "tls")]
use std::sync::Arc;
use std::{collections::VecDeque, fmt, io, net::SocketAddr};

#[cfg(feature = "tls")]
use flux_network::tls::ClientConfig;
use flux_network::{
    Framing, Group, NetworkCore, NetworkEvent, ReplayPolicy, TcpGroupConfig, Token, tls::Session,
};
use rand::Rng as _;
use serde::{Serialize, ser};
use tracing::warn;

const PROTOCOL_VERSION: i32 = 196_608;
const SCRAM_MECHANISM: &[u8] = b"SCRAM-SHA-256";
const NONCE_ALPHABET: &[u8] = b"abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789";
const DEFAULT_MAX_OUTPUT_BYTES: usize = 16 << 20;
const DEFAULT_MAX_QUEUED_BYTES: usize = 256 << 20;
const SSL_REQUEST_CODE: i32 = 80_877_103;
/// Plaintext decrypted per step; one TLS record's worth.
const TLS_READ_CHUNK: usize = 16 << 10;

/// Whether connections negotiate TLS, after libpq's `sslmode`. Every mode but
/// [`SslMode::Disable`] needs the `tls` feature.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum SslMode {
    /// Plaintext; the server is never asked for TLS.
    #[default]
    Disable,
    /// TLS when the server offers it, plaintext when it declines. An offered
    /// certificate is still verified, as under [`SslMode::Require`].
    Prefer,
    /// TLS or no connection. By default, verify the server name and
    /// certificate against the Mozilla roots (libpq's `verify-full`).
    Require,
    /// TLS or no connection, accepting any certificate: libpq's `require`.
    /// Encrypts, but does not authenticate the server.
    RequireUnverified,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct QueryId(u64);

/// Byte string for `bytea` columns; plain `&[u8]` and `Vec<u8>` serialize
/// as sequences, which the encoders reject.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Bytea<'a>(pub &'a [u8]);

impl serde::Serialize for Bytea<'_> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_bytes(self.0)
    }
}

#[derive(Debug, PartialEq, Eq)]
pub struct Column {
    pub name: String,
    pub oid: u32,
}

#[derive(Debug, PartialEq, Eq)]
pub struct Output {
    pub tag: String,
    pub columns: Vec<Column>,
    pub rows: Vec<Vec<Option<Vec<u8>>>>,
}

#[derive(Debug, PartialEq, Eq)]
pub enum Error {
    /// The server refused or aborted the request: SQLSTATE code and message.
    Server { code: String, message: String },
    /// Lost before a response; the server may or may not have run the request.
    Disconnected,
    /// The server asked for an authentication method this client does not
    /// speak.
    UnsupportedAuth(String),
    /// The server's reply exceeded `max_output_bytes`.
    TooLarge,
    /// A message arrived that fits no legal state.
    Protocol(&'static str),
}

type Outcome = (QueryId, Result<Output, Error>);

#[derive(Debug)]
pub struct EncodeError(pub(crate) String);

impl fmt::Display for EncodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for EncodeError {}

impl ser::Error for EncodeError {
    fn custom<T: fmt::Display>(message: T) -> Self {
        Self(message.to_string())
    }
}

struct Request {
    id: QueryId,
    sql: String,
    data: Option<Vec<u8>>,
}

impl Request {
    fn queued_len(&self) -> usize {
        self.sql.len() + self.data.as_ref().map_or(0, Vec::len)
    }

    fn encode(&self, out: &mut impl for<'b> Extend<&'b u8>) {
        out.extend(b"Q");
        out.extend(&((self.sql.len() + 5) as u32).to_be_bytes());
        out.extend(self.sql.as_bytes());
        out.extend(&[0]);
        if let Some(data) = &self.data {
            out.extend(b"d");
            out.extend(&((data.len() + 4) as u32).to_be_bytes());
            out.extend(data);
            out.extend(b"c");
            out.extend(&4u32.to_be_bytes());
        }
    }
}

struct ServerError {
    code: String,
    message: String,
}

struct InFlight {
    id: QueryId,
    copy: bool,
    columns: Vec<Column>,
    rows: Vec<Vec<Option<Vec<u8>>>>,
    tag: Option<String>,
    error: Option<ServerError>,
    bytes: usize,
}

enum Startup {
    AwaitAuth,
    SaslContinue(scram::Exchange),
    SaslFinal(scram::ServerFinal),
    AwaitReady,
}

enum State {
    Connecting,
    /// Awaiting the server's one-byte answer to `SSLRequest`.
    Negotiating,
    /// The startup message waits for the TLS handshake.
    #[cfg_attr(not(feature = "tls"), allow(dead_code))]
    Handshaking,
    Startup(Startup),
    Ready,
    Busy(InFlight),
    Dead,
}

struct Conn {
    token: Token,
    state: State,
    rx: Vec<u8>,
    /// Bytes for the wire, already encrypted when `tls` is set.
    outbox: Vec<u8>,
    tls: Option<Box<Session>>,
}

impl Conn {
    fn reset(&mut self, state: State) {
        self.state = state;
        self.rx.clear();
        self.outbox.clear();
        self.tls = None;
    }

    /// Appends the plaintext `cipher` carries to `rx`.
    fn decrypt(session: &mut Session, mut cipher: &[u8], rx: &mut Vec<u8>) -> io::Result<()> {
        loop {
            let filled = rx.len();
            rx.resize(filled + TLS_READ_CHUNK, 0);
            let read = session.read_plain(&mut cipher, &mut rx[filled..]);
            rx.truncate(filled + read.as_ref().map_or(0, |read| *read));
            // A drained `cipher` reads as end of stream.
            if read? == 0 {
                return Ok(());
            }
        }
    }

    fn in_flight(&self) -> Option<QueryId> {
        match &self.state {
            State::Busy(flight) => Some(flight.id),
            _ => None,
        }
    }

    fn fatal(&mut self, error: Error) -> Option<Outcome> {
        let id = self.in_flight();
        self.state = State::Dead;
        id.map(|id| (id, Err(error)))
    }
}

#[derive(Clone, Copy)]
struct Cursor<'a>(&'a [u8]);

impl<'a> Cursor<'a> {
    fn u8(&mut self) -> Option<u8> {
        let (first, rest) = self.0.split_first()?;
        self.0 = rest;
        Some(*first)
    }

    fn i16(&mut self) -> Option<i16> {
        let bytes = self.bytes(2)?;
        Some(i16::from_be_bytes([bytes[0], bytes[1]]))
    }

    fn i32(&mut self) -> Option<i32> {
        let bytes = self.bytes(4)?;
        Some(i32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]))
    }

    fn bytes(&mut self, len: usize) -> Option<&'a [u8]> {
        if self.0.len() < len {
            return None;
        }
        let (head, rest) = self.0.split_at(len);
        self.0 = rest;
        Some(head)
    }

    fn cstring(&mut self) -> Option<&'a [u8]> {
        let end = self.0.iter().position(|byte| *byte == 0)?;
        let value = &self.0[..end];
        self.0 = &self.0[end + 1..];
        Some(value)
    }

    fn rest(self) -> &'a [u8] {
        self.0
    }
}

pub struct Postgres {
    addr: SocketAddr,
    user: String,
    password: String,
    database: String,
    params: Vec<(String, String)>,
    ssl_mode: SslMode,
    #[cfg(feature = "tls")]
    server_name: Option<String>,
    #[cfg(feature = "tls")]
    tls_config: Option<Arc<ClientConfig>>,
    startup: Vec<u8>,
    tls_plain: Vec<u8>,
    tls_wire: Vec<u8>,
    connections: usize,
    max_output_bytes: usize,
    max_queued_bytes: usize,
    group: Option<Group>,
    conns: Vec<Conn>,
    queue: VecDeque<Request>,
    queued_bytes: usize,
    outcomes: Vec<Outcome>,
    next_id: u64,
}

impl Postgres {
    pub fn new(addr: SocketAddr) -> Self {
        Self {
            addr,
            user: "postgres".to_owned(),
            password: String::new(),
            database: String::new(),
            params: Vec::new(),
            ssl_mode: SslMode::Disable,
            #[cfg(feature = "tls")]
            server_name: None,
            #[cfg(feature = "tls")]
            tls_config: None,
            startup: Vec::new(),
            tls_plain: Vec::new(),
            tls_wire: Vec::new(),
            connections: 1,
            max_output_bytes: DEFAULT_MAX_OUTPUT_BYTES,
            max_queued_bytes: DEFAULT_MAX_QUEUED_BYTES,
            group: None,
            conns: Vec::new(),
            queue: VecDeque::new(),
            queued_bytes: 0,
            outcomes: Vec::new(),
            next_id: 0,
        }
    }

    pub fn with_credentials(mut self, user: &str, password: &str) -> Self {
        assert!(self.group.is_none(), "configure before connect");
        user.clone_into(&mut self.user);
        password.clone_into(&mut self.password);
        self
    }

    pub fn with_database(mut self, database: &str) -> Self {
        assert!(self.group.is_none(), "configure before connect");
        database.clone_into(&mut self.database);
        self
    }

    /// Sets a startup parameter such as `application_name`.
    pub fn with_parameter(mut self, name: &str, value: &str) -> Self {
        assert!(self.group.is_none(), "configure before connect");
        match self.params.iter_mut().find(|(n, _)| n == name) {
            Some((_, v)) => value.clone_into(v),
            None => self.params.push((name.to_owned(), value.to_owned())),
        }
        self
    }

    #[cfg(feature = "tls")]
    pub fn with_ssl_mode(mut self, mode: SslMode) -> Self {
        assert!(self.group.is_none(), "configure before connect");
        self.ssl_mode = mode;
        self
    }

    /// Names the server for TLS: sent as SNI and, when verifying, matched
    /// against its certificate. Defaults to the address's IP. Panics if
    /// `name` is neither a DNS name nor an IP address.
    #[cfg(feature = "tls")]
    pub fn with_server_name(mut self, name: &str) -> Self {
        assert!(self.group.is_none(), "configure before connect");
        tls::check_server_name(name);
        self.server_name = Some(name.to_owned());
        self
    }

    /// Uses `config` for every TLS handshake in [`SslMode::Require`] and
    /// [`SslMode::Prefer`], replacing the default Mozilla roots. This does
    /// not enable TLS. [`SslMode::RequireUnverified`] ignores this setting.
    ///
    /// This example trusts a private CA bundle and verifies the server name.
    /// ```no_run
    /// use std::sync::Arc;
    /// use flux_network::tls::rustls::{
    ///     self, ClientConfig, RootCertStore, pki_types::{CertificateDer, pem::PemObject},
    /// };
    /// use flux_postgres::{Postgres, SslMode};
    ///
    /// # fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// let mut roots = RootCertStore::empty();
    /// for cert in CertificateDer::pem_file_iter("ca.pem")? {
    ///     roots.add(cert?)?;
    /// }
    /// let config = ClientConfig::builder_with_provider(
    ///     Arc::new(rustls::crypto::aws_lc_rs::default_provider()),
    /// )
    /// .with_safe_default_protocol_versions()?
    /// .with_root_certificates(roots)
    /// .with_no_client_auth();
    /// let client = Postgres::new("127.0.0.1:5432".parse()?)
    ///     .with_ssl_mode(SslMode::Require)
    ///     .with_server_name("db.example.com")
    ///     .with_tls_config(Arc::new(config));
    /// # Ok(())
    /// # }
    /// ```
    #[cfg(feature = "tls")]
    pub fn with_tls_config(mut self, config: Arc<ClientConfig>) -> Self {
        assert!(self.group.is_none(), "configure before connect");
        self.tls_config = Some(config);
        self
    }

    #[cfg(feature = "tls")]
    fn tls_session(&self) -> Session {
        let name = self.server_name.clone().unwrap_or_else(|| self.addr.ip().to_string());
        let session = Session::new(&name);
        match (self.ssl_mode, &self.tls_config) {
            (SslMode::RequireUnverified, _) => session.with_config(tls::unverified()),
            (_, Some(config)) => session.with_config(config.clone()),
            _ => session,
        }
    }

    pub fn with_connections(mut self, connections: usize) -> Self {
        assert!(connections > 0 && self.group.is_none(), "nonzero, before connect");
        self.connections = connections;
        self
    }

    pub fn with_max_output_bytes(mut self, max_output_bytes: usize) -> Self {
        assert!(max_output_bytes > 0, "max_output_bytes must be nonzero");
        self.max_output_bytes = max_output_bytes;
        self
    }

    /// Bound on queued body bytes; a request that would exceed it is
    /// refused, so accepted work is never dropped.
    pub fn with_max_queued_bytes(mut self, max_queued_bytes: usize) -> Self {
        self.max_queued_bytes = max_queued_bytes;
        self
    }

    /// Queues `sql` as one simple-protocol statement, or `None` when the
    /// queue is full.
    pub fn query(&mut self, sql: &str) -> Option<QueryId> {
        if self.full_for(sql.len()) {
            return None;
        }
        Some(self.enqueue(sql.to_owned(), None))
    }

    /// Queues `data` as the body of a `COPY ... FROM STDIN` statement,
    /// handing it back when the queue is full.
    pub fn copy(&mut self, sql: &str, data: Vec<u8>) -> Result<QueryId, Vec<u8>> {
        if self.full_for(sql.len() + data.len()) {
            return Err(data);
        }
        Ok(self.enqueue(sql.to_owned(), Some(data)))
    }

    /// Encodes `rows` as `COPY BINARY` and queues them for `table`, naming
    /// the columns after the first row's fields. A full queue hands the encoded
    /// body back for a later [`Postgres::copy`]. Panics on an empty batch or
    /// an unencodable row; a row shaped unlike the first is refused by the
    /// server.
    pub fn copy_rows<T: Serialize>(&mut self, table: &str, rows: &[T]) -> Result<QueryId, Vec<u8>> {
        let mut body = Vec::new();
        let columns = copybinary::encode_batch(&mut body, rows).expect("COPY BINARY rows");
        self.copy(&Self::copy_statement(table, &columns, "BINARY"), body)
    }

    /// Encodes `rows` as `COPY TEXT` and queues them for `table`, naming the
    /// columns after the first row's fields. Slower server-side than
    /// [`Postgres::copy_rows`], but it carries the types that only have a
    /// text form, such as timestamps, numerics, and enum labels. Panics like
    /// [`Postgres::copy_rows`]; a row shaped unlike the first is refused by the
    /// server.
    pub fn copy_text_rows<T: Serialize>(
        &mut self,
        table: &str,
        rows: &[T],
    ) -> Result<QueryId, Vec<u8>> {
        let mut body = Vec::new();
        let columns = copytext::encode_batch(&mut body, rows).expect("COPY TEXT rows");
        self.copy(&Self::copy_statement(table, &columns, "TEXT"), body)
    }

    fn enqueue(&mut self, sql: String, data: Option<Vec<u8>>) -> QueryId {
        let id = QueryId(self.next_id);
        self.next_id += 1;
        let request = Request { id, sql, data };
        self.queued_bytes += request.queued_len();
        self.queue.push_back(request);
        id
    }

    fn full_for(&self, len: usize) -> bool {
        self.queued_bytes + len > self.max_queued_bytes
    }

    fn pop_queued(&mut self) -> Option<Request> {
        let request = self.queue.pop_front()?;
        self.queued_bytes -= request.queued_len();
        Some(request)
    }

    fn copy_statement(table: &str, columns: &[&str], format: &str) -> String {
        let quoted: Vec<_> =
            columns.iter().map(|c| format!("\"{}\"", c.replace('"', "\"\""))).collect();
        format!("COPY {table} ({}) FROM STDIN (FORMAT {format})", quoted.join(", "))
    }

    fn startup_bytes(user: &str, database: &str, params: &[(String, String)]) -> Vec<u8> {
        let mut body = Vec::new();
        body.extend_from_slice(&PROTOCOL_VERSION.to_be_bytes());
        let mut param = |name: &str, value: &str| {
            body.extend_from_slice(name.as_bytes());
            body.push(0);
            body.extend_from_slice(value.as_bytes());
            body.push(0);
        };
        param("user", user);
        if !database.is_empty() {
            param("database", database);
        }
        for (name, value) in params {
            param(name, value);
        }
        body.push(0);
        let mut out = Vec::with_capacity(body.len() + 4);
        out.extend_from_slice(&((body.len() + 4) as u32).to_be_bytes());
        out.extend_from_slice(&body);
        out
    }

    /// Opens the pool; the builders must have run, and [`Postgres::drive`]
    /// never opens anything itself.
    pub fn connect(&mut self, net: &mut NetworkCore) {
        assert!(self.group.is_none(), "connect once");
        self.startup = Self::startup_bytes(&self.user, &self.database, &self.params);
        let on_connect_msg = if self.ssl_mode == SslMode::Disable {
            self.startup.clone()
        } else {
            [8i32.to_be_bytes(), SSL_REQUEST_CODE.to_be_bytes()].concat()
        };
        let group = net.add_group(TcpGroupConfig {
            name: "postgres",
            framing: Framing::Raw,
            replay: ReplayPolicy::Drop,
            max_frame_size: usize::MAX,
            on_connect_msg: Some(on_connect_msg),
            ..Default::default()
        });
        self.group = Some(group);
        for _ in 0..self.connections {
            let token = net.connect(group, self.addr);
            self.conns.push(Conn {
                token,
                state: State::Connecting,
                rx: Vec::new(),
                outbox: Vec::new(),
                tls: None,
            });
        }
    }

    /// Sends queued requests on idle connections, then delivers each finished
    /// request's outcome to `handler` exactly once.
    pub fn drive<F>(&mut self, net: &mut NetworkCore, mut handler: F)
    where
        F: FnMut(QueryId, Result<Output, Error>),
    {
        assert!(self.group.is_some(), "connect before drive");
        for conn in &mut self.conns {
            if matches!(conn.state, State::Dead) {
                net.disconnect(conn.token);
            } else if !conn.outbox.is_empty() &&
                net.send_with(conn.token, |buf| buf.extend_from_slice(&conn.outbox))
            {
                conn.outbox.clear();
            }
        }
        for index in 0..self.conns.len() {
            if !matches!(self.conns[index].state, State::Ready) {
                continue;
            }
            let Some(request) = self.pop_queued() else { break };
            let Self { conns, tls_plain, tls_wire, .. } = &mut *self;
            let conn = &mut conns[index];
            // Encrypting inside the serializer leaves the session untouched
            // when the send is refused, so the request can be requeued.
            let sent = net.send_with(conn.token, |buf| match conn.tls.as_mut() {
                None => request.encode(buf),
                Some(session) => {
                    tls_plain.clear();
                    request.encode(tls_plain);
                    tls_wire.clear();
                    session.encrypt(tls_plain, tls_wire);
                    buf.extend_from_slice(tls_wire);
                }
            });
            if !sent {
                self.queued_bytes += request.queued_len();
                self.queue.push_front(request);
                continue;
            }
            self.conns[index].state = State::Busy(InFlight {
                id: request.id,
                copy: request.data.is_some(),
                columns: Vec::new(),
                rows: Vec::new(),
                tag: None,
                error: None,
                bytes: 0,
            });
        }
        for (id, outcome) in self.outcomes.drain(..) {
            handler(id, outcome);
        }
    }

    /// Removes every pooled endpoint; queued and in-flight requests are
    /// dropped without outcomes.
    pub fn close(self, net: &mut NetworkCore) {
        for conn in &self.conns {
            net.remove(conn.token);
        }
    }

    fn conn_index(&self, group: Group, token: Token) -> Option<usize> {
        if self.group != Some(group) {
            return None;
        }
        self.conns.iter().position(|conn| conn.token == token)
    }

    /// Handles the server's answer to `SSLRequest`, which precedes any TLS
    /// and so arrives alone; anything after it is unencrypted and refused.
    fn negotiate(&mut self, index: usize, payload: &[u8]) {
        match payload {
            #[cfg(feature = "tls")]
            [b'S'] => {
                let mut session = Box::new(self.tls_session());
                let conn = &mut self.conns[index];
                session.start(&mut conn.outbox);
                conn.tls = Some(session);
                conn.state = State::Handshaking;
            }
            [b'N'] if self.ssl_mode == SslMode::Prefer => {
                let conn = &mut self.conns[index];
                conn.outbox.extend_from_slice(&self.startup);
                conn.state = State::Startup(Startup::AwaitAuth);
            }
            [b'N'] => {
                warn!(ssl_mode = ?self.ssl_mode, "postgres refused TLS");
                self.conns[index].state = State::Dead;
            }
            _ => {
                warn!(len = payload.len(), "postgres answered SSLRequest unexpectedly");
                self.conns[index].state = State::Dead;
            }
        }
    }

    /// Returns whether the event belonged to this client. Outcomes queue
    /// inside and are delivered by [`Postgres::drive`].
    pub fn on_event(&mut self, event: &NetworkEvent) -> bool {
        match *event {
            NetworkEvent::Accepted { .. } => false,
            NetworkEvent::Connected { group, token, .. } |
            NetworkEvent::Disconnected { group, token, .. } => {
                let Some(index) = self.conn_index(group, token) else { return false };
                let negotiate = self.ssl_mode != SslMode::Disable;
                let conn = &mut self.conns[index];
                if let Some(id) = conn.in_flight() {
                    self.outcomes.push((id, Err(Error::Disconnected)));
                }
                conn.reset(match event {
                    NetworkEvent::Connected { .. } if negotiate => State::Negotiating,
                    NetworkEvent::Connected { .. } => State::Startup(Startup::AwaitAuth),
                    _ => State::Connecting,
                });
                true
            }
            NetworkEvent::Message { group, token, payload, .. } => {
                let Some(index) = self.conn_index(group, token) else { return false };
                if matches!(self.conns[index].state, State::Negotiating) {
                    self.negotiate(index, payload);
                    return true;
                }
                let Self { conns, outcomes, user, password, max_output_bytes, startup, .. } = self;
                let max_output_bytes = *max_output_bytes;
                let conn = &mut conns[index];
                if matches!(conn.state, State::Dead) {
                    return true;
                }
                // Replies queued below are plaintext until encrypted at the end.
                let plain_from = conn.outbox.len();
                if let Some(session) = conn.tls.as_mut() {
                    if let Err(error) = Conn::decrypt(session, payload, &mut conn.rx) {
                        warn!(%error, "postgres TLS session failed");
                        outcomes.extend(conn.fatal(Error::Protocol("TLS session failed")));
                        return true;
                    }
                    if matches!(conn.state, State::Handshaking) && !session.is_handshaking() {
                        conn.outbox.extend_from_slice(startup);
                        conn.state = State::Startup(Startup::AwaitAuth);
                    }
                } else {
                    conn.rx.extend_from_slice(payload);
                }
                let mut outcome = None;
                if conn.rx.len() > max_output_bytes {
                    outcome = conn.fatal(Error::TooLarge);
                    conn.rx.clear();
                } else {
                    let mut rx = std::mem::take(&mut conn.rx);
                    let mut consumed = 0;
                    while outcome.is_none() && !matches!(conn.state, State::Dead) {
                        if rx.len() - consumed < 5 {
                            break;
                        }
                        let len = u32::from_be_bytes([
                            rx[consumed + 1],
                            rx[consumed + 2],
                            rx[consumed + 3],
                            rx[consumed + 4],
                        ]) as usize;
                        if len < 4 {
                            outcome = conn.fatal(Error::Protocol("message length below 4"));
                            break;
                        }
                        if rx.len() - consumed < 1 + len {
                            break;
                        }
                        let tag = rx[consumed];
                        let body = &rx[consumed + 5..consumed + 1 + len];
                        consumed += 1 + len;
                        outcome = conn
                            .state
                            .on_message(
                                &mut conn.outbox,
                                user,
                                password,
                                max_output_bytes,
                                tag,
                                body,
                            )
                            .unwrap_or_else(|error| conn.fatal(error));
                    }
                    if !matches!(conn.state, State::Dead) {
                        rx.drain(..consumed);
                        conn.rx = rx;
                    }
                }
                // Also flushes the session's own records, such as the
                // handshake's final flight.
                if let Some(session) = conn.tls.as_mut() {
                    let plain = conn.outbox.split_off(plain_from);
                    session.encrypt(&plain, &mut conn.outbox);
                }
                if let Some(outcome) = outcome {
                    outcomes.push(outcome);
                }
                true
            }
        }
    }

    fn parse_columns(body: &[u8]) -> Result<Vec<Column>, Error> {
        let mut cursor = Cursor(body);
        let count = cursor.i16().ok_or(Error::Protocol("truncated row description"))?;
        if count < 0 {
            return Err(Error::Protocol("negative row description count"));
        }
        let mut columns = Vec::with_capacity(count as usize);
        for _ in 0..count {
            let name = cursor.cstring().ok_or(Error::Protocol("truncated row description"))?;
            cursor.i32().ok_or(Error::Protocol("truncated row description"))?;
            cursor.i16().ok_or(Error::Protocol("truncated row description"))?;
            let oid = cursor.i32().ok_or(Error::Protocol("truncated row description"))? as u32;
            cursor.i16().ok_or(Error::Protocol("truncated row description"))?;
            cursor.i32().ok_or(Error::Protocol("truncated row description"))?;
            cursor.i16().ok_or(Error::Protocol("truncated row description"))?;
            columns.push(Column { name: String::from_utf8_lossy(name).into_owned(), oid });
        }
        Ok(columns)
    }

    fn parse_row(body: &[u8]) -> Result<Vec<Option<Vec<u8>>>, Error> {
        let mut cursor = Cursor(body);
        let count = cursor.i16().ok_or(Error::Protocol("truncated data row"))?;
        if count < 0 {
            return Err(Error::Protocol("negative data row count"));
        }
        let mut row = Vec::with_capacity(count as usize);
        for _ in 0..count {
            let len = cursor.i32().ok_or(Error::Protocol("truncated data row"))?;
            if len < 0 {
                row.push(None);
            } else {
                let field =
                    cursor.bytes(len as usize).ok_or(Error::Protocol("truncated data row"))?;
                row.push(Some(field.to_vec()));
            }
        }
        Ok(row)
    }

    fn command_tag(body: &[u8]) -> Result<String, Error> {
        let mut cursor = Cursor(body);
        let tag = cursor.cstring().ok_or(Error::Protocol("truncated command tag"))?;
        Ok(String::from_utf8_lossy(tag).into_owned())
    }

    fn parse_error(body: &[u8]) -> ServerError {
        let mut cursor = Cursor(body);
        let mut code = String::new();
        let mut message = String::new();
        while let Some(field) = cursor.u8() {
            if field == 0 {
                break;
            }
            let value = cursor.cstring().unwrap_or_default();
            match field {
                b'C' => code = String::from_utf8_lossy(value).into_owned(),
                b'M' => message = String::from_utf8_lossy(value).into_owned(),
                _ => {}
            }
        }
        ServerError { code, message }
    }

    fn queue_raw(outbox: &mut Vec<u8>, tag: u8, body: &[u8]) {
        outbox.push(tag);
        outbox.extend_from_slice(&((body.len() + 4) as u32).to_be_bytes());
        outbox.extend_from_slice(body);
    }

    fn queue_cstring(outbox: &mut Vec<u8>, tag: u8, value: &[u8]) {
        outbox.push(tag);
        outbox.extend_from_slice(&((value.len() + 5) as u32).to_be_bytes());
        outbox.extend_from_slice(value);
        outbox.push(0);
    }
}

impl State {
    fn on_message(
        &mut self,
        outbox: &mut Vec<u8>,
        user: &str,
        password: &str,
        max_output: usize,
        tag: u8,
        body: &[u8],
    ) -> Result<Option<Outcome>, Error> {
        match self {
            Self::Connecting => Err(Error::Protocol("message arrived before connect completed")),
            Self::Negotiating | Self::Handshaking => {
                Err(Error::Protocol("message arrived before TLS was established"))
            }
            Self::Dead => Ok(None),
            Self::Ready => match tag {
                b'Z' | b'A' | b'K' | b'N' | b'S' => Ok(None),
                b'E' => {
                    let error = Postgres::parse_error(body);
                    warn!(code = %error.code, message = %error.message, "postgres errored while idle");
                    Err(Error::Protocol("server error with no query in flight"))
                }
                _ => Err(Error::Protocol("message arrived with no query in flight")),
            },
            Self::Startup(startup) => {
                if startup.on_message(outbox, user, password, tag, body)? {
                    *self = Self::Ready;
                }
                Ok(None)
            }
            Self::Busy(flight) => match flight.on_message(max_output, tag, body)? {
                Some(result) => {
                    let id = flight.id;
                    *self = Self::Ready;
                    Ok(Some((id, result)))
                }
                None => Ok(None),
            },
        }
    }
}

impl Startup {
    fn on_message(
        &mut self,
        outbox: &mut Vec<u8>,
        user: &str,
        password: &str,
        tag: u8,
        body: &[u8],
    ) -> Result<bool, Error> {
        match tag {
            b'R' => self.auth(outbox, user, password, body),
            b'E' => {
                let error = Postgres::parse_error(body);
                warn!(code = %error.code, message = %error.message, "postgres rejected the connection");
                Err(Error::Server { code: error.code, message: error.message })
            }
            b'Z' => match self {
                Self::AwaitReady => Ok(true),
                _ => Err(Error::Protocol("ready arrived before authentication completed")),
            },
            b'T' | b'D' | b'C' | b'I' => {
                Err(Error::Protocol("query results arrived during startup"))
            }
            b'G' | b'H' | b'W' | b'c' | b'd' => {
                Err(Error::Protocol("COPY message arrived during startup"))
            }
            _ => Ok(false),
        }
    }

    fn auth(
        &mut self,
        outbox: &mut Vec<u8>,
        user: &str,
        password: &str,
        body: &[u8],
    ) -> Result<bool, Error> {
        let mut cursor = Cursor(body);
        let method = cursor.i32().ok_or(Error::Protocol("truncated authentication message"))?;
        match self {
            Self::AwaitAuth => match method {
                0 => {
                    *self = Self::AwaitReady;
                    Ok(false)
                }
                3 => {
                    Postgres::queue_cstring(outbox, b'p', password.as_bytes());
                    Ok(false)
                }
                10 => {
                    let mut mechanisms = Vec::new();
                    let mut scram = false;
                    while let Some(name) = cursor.cstring() {
                        if name.is_empty() {
                            break;
                        }
                        scram |= name == SCRAM_MECHANISM;
                        mechanisms.push(String::from_utf8_lossy(name).into_owned());
                    }
                    if !scram {
                        warn!(
                            mechanisms = mechanisms.join(","),
                            "postgres offered no supported SASL mechanism"
                        );
                        return Err(Error::UnsupportedAuth(format!(
                            "SASL({})",
                            mechanisms.join(",")
                        )));
                    }
                    let cnonce: String = {
                        let mut rng = rand::rng();
                        (0..24)
                            .map(|_| {
                                NONCE_ALPHABET[rng.random_range(0..NONCE_ALPHABET.len())] as char
                            })
                            .collect()
                    };
                    let (exchange, response) = scram::Exchange::start(user, &cnonce);
                    Postgres::queue_raw(outbox, b'p', &response);
                    *self = Self::SaslContinue(exchange);
                    Ok(false)
                }
                _ => {
                    let name = match method {
                        2 => "KerberosV5".to_owned(),
                        5 => "MD5".to_owned(),
                        6 => "SCM credential".to_owned(),
                        7 => "GSS".to_owned(),
                        8 => "GSS continue".to_owned(),
                        9 => "SSPI".to_owned(),
                        _ => format!("authentication type {method}"),
                    };
                    warn!(method, "postgres asked for an unsupported authentication method");
                    Err(Error::UnsupportedAuth(name))
                }
            },
            Self::SaslContinue(exchange) => match method {
                11 => {
                    let (server_final, response) =
                        exchange.client_final(password, cursor.rest()).map_err(|message| {
                            warn!(%message, "SCRAM exchange failed");
                            Error::Protocol(message)
                        })?;
                    Postgres::queue_raw(outbox, b'p', &response);
                    *self = Self::SaslFinal(server_final);
                    Ok(false)
                }
                _ => Err(Error::Protocol("authentication message out of sequence")),
            },
            Self::SaslFinal(server_final) => match method {
                12 => {
                    server_final.verify(cursor.rest()).map_err(|message| {
                        warn!(%message, "SCRAM exchange failed");
                        Error::Protocol(message)
                    })?;
                    *self = Self::AwaitReady;
                    Ok(false)
                }
                _ => Err(Error::Protocol("authentication message out of sequence")),
            },
            Self::AwaitReady => match method {
                0 => Ok(false),
                _ => Err(Error::Protocol("authentication message out of sequence")),
            },
        }
    }
}

impl InFlight {
    fn on_message(
        &mut self,
        max_output: usize,
        tag: u8,
        body: &[u8],
    ) -> Result<Option<Result<Output, Error>>, Error> {
        match tag {
            b'T' if !self.copy => {
                let columns = Postgres::parse_columns(body)?;
                self.bytes += body.len();
                if self.bytes > max_output {
                    return Err(Error::TooLarge);
                }
                if self.tag.is_some() {
                    self.columns.clear();
                    self.rows.clear();
                    self.tag = None;
                }
                self.columns = columns;
                Ok(None)
            }
            b'D' if !self.copy => {
                let row = Postgres::parse_row(body)?;
                self.bytes += body.len();
                if self.bytes > max_output {
                    return Err(Error::TooLarge);
                }
                self.rows.push(row);
                Ok(None)
            }
            b'I' if !self.copy => {
                if self.tag.is_none() {
                    self.tag = Some(String::new());
                }
                Ok(None)
            }
            b'G' if self.copy => {
                if self.tag.is_some() || self.error.is_some() {
                    return Err(Error::Protocol("second COPY FROM STDIN in one copy()"));
                }
                Ok(None)
            }
            b'C' => {
                self.tag = Some(Postgres::command_tag(body)?);
                Ok(None)
            }
            b'E' => {
                self.error = Some(Postgres::parse_error(body));
                Ok(None)
            }
            b'Z' => {
                let result = match self.error.take() {
                    Some(error) => Err(Error::Server { code: error.code, message: error.message }),
                    None => Ok(Output {
                        tag: self.tag.take().unwrap_or_default(),
                        columns: std::mem::take(&mut self.columns),
                        rows: std::mem::take(&mut self.rows),
                    }),
                };
                Ok(Some(result))
            }
            b'R' => Err(Error::Protocol("authentication message outside startup")),
            b'G' => Err(Error::Protocol("COPY FROM STDIN needs copy(), not query()")),
            b'T' | b'D' | b'I' => Err(Error::Protocol("query results arrived in COPY")),
            b'H' | b'W' | b'c' | b'd' => Err(Error::Protocol("COPY TO STDOUT is not supported")),
            _ => Ok(None),
        }
    }
}

#[cfg(test)]
mod tests {
    use base64::{Engine as _, engine::general_purpose::STANDARD};
    use hmac::{Hmac, Mac};
    use sha2::Sha256;

    use super::*;

    fn auth_body(method: i32, payload: &[u8]) -> Vec<u8> {
        let mut body = method.to_be_bytes().to_vec();
        body.extend_from_slice(payload);
        body
    }

    fn start_scram(startup: &mut Startup, outbox: &mut Vec<u8>) -> String {
        let mut mechanisms = b"SCRAM-SHA-256\0".to_vec();
        mechanisms.push(0);
        assert_eq!(
            startup.on_message(outbox, "user", "pencil", b'R', &auth_body(10, &mechanisms)),
            Ok(false)
        );
        // Outbox holds: 'p' + u32 len + "SCRAM-SHA-256\0" + u32 msg_len +
        // "n,,n=user,r=<cnonce>".
        let cnonce_start = outbox.windows(3).position(|w| w == b",r=").unwrap() + 3;
        String::from_utf8(outbox[cnonce_start..].to_vec()).unwrap()
    }

    #[test]
    fn rejects_unchallenged_sasl_final() {
        let mut startup = Startup::AwaitAuth;
        let mut outbox = Vec::new();
        let _cnonce = start_scram(&mut startup, &mut outbox);

        // Forge a server-final signature using an all-zero salted password and empty
        // auth message.
        let mut server_key = Hmac::<Sha256>::new_from_slice(&[0u8; 32]).unwrap();
        server_key.update(b"Server Key");
        let server_key = server_key.finalize().into_bytes();
        let mut sig = Hmac::<Sha256>::new_from_slice(&server_key).unwrap();
        sig.update(b"");
        let forged = format!("v={}", STANDARD.encode(sig.finalize().into_bytes()));

        assert_eq!(
            startup.on_message(
                &mut outbox,
                "user",
                "pencil",
                b'R',
                &auth_body(12, forged.as_bytes())
            ),
            Err(Error::Protocol("authentication message out of sequence"))
        );
    }

    #[test]
    fn rejects_repeated_sasl_continue() {
        let mut startup = Startup::AwaitAuth;
        let mut outbox = Vec::new();
        let cnonce = start_scram(&mut startup, &mut outbox);

        let challenge = format!("r={cnonce}SERVER,s={},i=1", STANDARD.encode(b"salt"));
        let msg = auth_body(11, challenge.as_bytes());
        assert_eq!(startup.on_message(&mut outbox, "user", "pencil", b'R', &msg), Ok(false));
        let len_after_first = outbox.len();

        // A second SASLContinue must be rejected without running PBKDF2 again.
        let heavy = format!("r={cnonce}SERVER,s={},i=4000000", STANDARD.encode(b"salt"));
        assert_eq!(
            startup.on_message(
                &mut outbox,
                "user",
                "pencil",
                b'R',
                &auth_body(11, heavy.as_bytes())
            ),
            Err(Error::Protocol("authentication message out of sequence"))
        );
        assert_eq!(outbox.len(), len_after_first);
    }
}
