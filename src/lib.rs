#![forbid(unsafe_code)]

//! Streams that arrive as MSMQ messages over HTTP. One message is one
//! Stream.
//!
//! MSMQ is the queue every Windows shop of the `BizTalk` era already runs,
//! and between machines it speaks SRMP: the message as a SOAP envelope —
//! who it is for, what it is, when it was sent — with the body attached
//! after it in a `multipart/related` POST to `http://<host>/msmq/<queue>`
//! (MS-MQSRM). A Receive Location is the queue's HTTP end: it takes one
//! POST, reads the envelope (`envelope.rs`) and the attachment it names
//! (`mime.rs`), answers `200 OK`, and hands the attachment on as the Stream,
//! bytes as they are. A Send Location composes the same envelope around a
//! Stream and POSTs it, over the http technology the manifest names as the
//! carrier. The binary MSMQ protocol on port 1801 (MS-MQQB) is a machine's
//! own and is not spoken here; SRMP is what MSMQ itself uses to cross one.
//!
//! A queue is not an artifact anyone claims: MSMQ delivers a message once,
//! and the `200 OK` is the receipt, so [`Transport::claims`] answers
//! `None`. The one ceiling is MSMQ's own: a message is at most four
//! mebibytes, and a Stream over that is refused before a request is
//! formed.
//!
//! The origin URI is the queue with the message id as its fragment:
//! `msmq://node-b/orders#uuid:7@node-a`. A send target is
//! `msmq://<host>/<queue>`, the queue's HTTP URL
//! `http://<host>/msmq/<queue>`, or MSMQ's own format name for it,
//! `DIRECT=HTTP://<host>/msmq/<queue>` (`queue.rs`). Each has a guarded form —
//! `msmqs://`, `https://`, `DIRECT=HTTPS://` — sent over HTTPS through the
//! http technology's endpoint, as as2, as4 and webdav are; TLS is its `tls`
//! feature (ADR-0033), and without it an https queue is refused rather
//! than written in the clear.
//!
//! The transport is its own far end (ADR-0051): [`Loopback`] stands the
//! queue's HTTP end up on an ephemeral port and takes the one POST.
//!
//! **Built with its `declaration` feature alone** the crate is
//! [`declaration`]. The code is behind the default feature, the http
//! technology with it.

#[cfg(feature = "default")]
pub mod composed;
#[cfg(feature = "default")]
mod configured;
#[cfg(feature = "declaration")]
pub mod declaration;
#[cfg(feature = "default")]
pub mod envelope;
#[cfg(feature = "default")]
pub mod mime;
#[cfg(feature = "default")]
mod queue;

#[cfg(feature = "default")]
use std::net::TcpListener;
#[cfg(feature = "default")]
use std::sync::atomic::AtomicU64;
#[cfg(feature = "default")]
use std::time::Duration;

#[cfg(feature = "default")]
pub use envelope::Envelope;
#[cfg(feature = "default")]
use http::endpoint::{Connections, Offer};
#[cfg(feature = "default")]
use http::inbound::{Heard, Inbound};
#[cfg(feature = "default")]
use http::server;
#[cfg(feature = "default")]
use net::Endpoint;
#[cfg(feature = "default")]
use net::http::{Request, Response};
#[cfg(feature = "default")]
pub use queue::queue_url;
#[cfg(feature = "default")]
use transport::error::{Result, TransportError, protocol_error};
#[cfg(feature = "default")]
use transport::listening::Listening;
#[cfg(feature = "default")]
use transport::loopback::{FarEnd, LOOPBACK_TIMEOUT, Loopback};
#[cfg(feature = "default")]
use transport::{ArrivalIdentity, Arrived, Configured, Directions, Taken, Transport, Verdict};
#[cfg(feature = "default")]
use xcore::{Clock, SystemClock};

/// The most one MSMQ message carries: four mebibytes.
#[cfg(feature = "default")]
#[must_use]
pub const fn ceiling() -> usize {
    4 * 1024 * 1024
}

/// The boundary every message this transport composes travels under.
#[cfg(feature = "default")]
const BOUNDARY: &str = "MSMQ - SOAP boundary, 12345";

#[cfg(feature = "default")]
pub struct MsmqTransport {
    bind: String,
    host: String,
    next: AtomicU64,
    timeout: Option<Duration>,
    /// The connections kept to the queues' HTTP ends.
    connections: Connections,
    /// The listener a Receive Location keeps, and senders' connections.
    inbound: Inbound,
}

/// What one POST earns at a far end: the message it carries and `200`, or
/// `400` and the refusal where it is not an SRMP message.
#[cfg(feature = "default")]
fn answer(request: &Request) -> (Result<Taken>, Response) {
    match take(request) {
        Ok(taken) => (Ok(taken), Response::new(200)),
        Err(error) => {
            let refusal = refusal(&error);
            (Err(error), refusal)
        }
    }
}

/// What a POST that is not an SRMP message is answered: `400` and why.
#[cfg(feature = "default")]
fn refusal(error: &TransportError) -> Response {
    Response::new(400).body(error.message.as_bytes())
}

/// What a sender is answered once its message's receive cycle has ended:
/// `200` when it was accepted, as an MSMQ queue's HTTP end answers; `401`,
/// `403` or `422` when it was refused (`http::server::refused`), a client
/// error the sender does not send again; `503` when Xmip could not
/// complete the cycle, so the sender keeps the message and sends it again.
#[cfg(feature = "default")]
fn verdict(verdict: Verdict) -> Response {
    match verdict {
        Verdict::Accepted => Response::new(200),
        Verdict::Refused(_) | Verdict::Failed => server::verdict(verdict),
    }
}

#[cfg(feature = "default")]
impl MsmqTransport {
    /// Listen at `bind` as the queue's HTTP end, and sign messages as
    /// `host`.
    #[must_use]
    pub fn new(bind: impl Into<String>, host: impl Into<String>) -> Self {
        Self {
            bind: bind.into(),
            host: host.into(),
            next: AtomicU64::new(1),
            timeout: None,
            connections: Connections::new(),
            inbound: Inbound::new(),
        }
    }

    /// Bind and report the address actually assigned.
    ///
    /// # Errors
    /// Where the address is taken, malformed, or not permitted.
    pub fn bind(&self) -> Result<(TcpListener, String)> {
        server::listen(&self.bind, &queue::SCHEMES)
    }

    /// Take one message from an already-bound listener: one POST, read,
    /// answered.
    ///
    /// # Errors
    /// Where the connection could not be accepted or read, or the request
    /// was not an SRMP message — which is answered `400` and refused.
    pub fn accept_one(&self, listener: &TcpListener) -> Result<Taken> {
        let clock = std::sync::Arc::clone(self.connections.clock());
        server::serve_one_from(listener, self.timeout, clock, |request, peer| {
            let (taken, response) = answer(request);
            let sender = server::Sender::of(request, peer);
            (taken.map(|taken| sender.taken(taken)), response)
        })?
    }
}

/// The Stream a request carries, with the queue and id it carries it under.
///
/// # Errors
/// Where the request is not a POST to `/msmq/<queue>`, not
/// `multipart/related`, carries no SRMP envelope or one that is not UTF-8
/// text, or names an attachment that is not there. The attachment is bytes
/// and is carried as it arrived.
#[cfg(feature = "default")]
pub fn take(request: &Request) -> Result<Taken> {
    if request.method != "POST" {
        return Err(protocol_error(format!(
            "a {} where MSMQ POSTs",
            request.method
        )));
    }
    let queue = request
        .path
        .strip_prefix("/msmq/")
        .filter(|queue| !queue.is_empty())
        .ok_or_else(|| protocol_error(format!("{:?} is not /msmq/<queue>", request.path)))?;
    let boundary = codec::mime::boundary_of(
        request.header_value("Content-Type").unwrap_or_default(),
        "multipart/related",
    )?;
    let parts = mime::parts(boundary, &request.body)?;
    let first = parts
        .first()
        .ok_or_else(|| protocol_error("a message with no envelope"))?;
    let envelope = std::str::from_utf8(&first.body).map_err(|refused| {
        protocol_error(format!(
            "an SRMP envelope that is not UTF-8 text: {refused}"
        ))
    })?;
    let envelope = envelope::parse(envelope)?;
    let body = parts
        .iter()
        .find(|part| part.content_id() == Some(envelope.body_id.as_str()))
        .ok_or_else(|| protocol_error(format!("no attachment {:?}", envelope.body_id)))?;
    let host = request.header_value("Host").unwrap_or("localhost");
    Ok(Taken::new(
        format!("msmq://{host}/{queue}#{}", envelope.id),
        body.body.clone(),
    ))
}

#[cfg(feature = "default")]
fn now() -> u64 {
    u64::try_from(SystemClock.unix_seconds()).unwrap_or(0)
}

#[cfg(feature = "default")]
impl Transport for MsmqTransport {
    fn name(&self) -> &'static str {
        "msmq"
    }

    fn directions(&self) -> Directions {
        Directions::BOTH
    }

    fn turned_away(&self) -> transport::Turned {
        self.inbound.turned_away()
    }
    fn arrivals(&self) -> transport::Arrivals {
        transport::answer::ONE_AT_A_TIME
    }

    fn waiting(&self) -> transport::Waiting {
        transport::Waiting::Waits("the listener waits for a message to be posted")
    }

    /// The next message from whichever sender posts first, on the listener
    /// its open bound and the connections senders keep. The
    /// sender waits for its answer until the receive cycle has ended:
    /// `200` when it accepted the message, `503` when it refused it, so the
    /// sender sends it again. What is not an SRMP message is answered `400`
    /// at once, its sender turned away, and the receive goes on.
    fn receive_up_to(&self, _most: usize) -> Result<Vec<Arrived>> {
        let ((taken, sender), reply) =
            self.inbound
                .next(self.timeout, |request, peer| match take(&request) {
                    Ok(taken) => Heard::Waiting((taken, server::Sender::of(&request, peer))),
                    Err(error) => {
                        let refusal = refusal(&error);
                        Heard::Refused(error, refusal)
                    }
                })?;
        let reply = reply.ok_or_else(|| protocol_error("a message answered unheard"))?;
        Ok(vec![sender.on(Arrived::whole(
            taken.origin_uri,
            taken.bytes,
            reply.acknowledgement(verdict),
        ))])
    }

    fn sending(&self) -> transport::Sending {
        transport::Sending::Streamed(
            "the attachment is written as it is read, between the envelope and the boundary",
        )
    }

    /// POST the Message as one message to the queue the target names, its
    /// attachment written as it is read. The key goes in the SRMP
    /// envelope's message id, `uuid:<key>@<host>`, by which the receiving
    /// queue manager tells a message sent again from one it holds.
    fn send_from(&self, target: &str, outgoing: transport::Outgoing<'_>) -> Result<()> {
        self.post(target, &outgoing)
    }
}

#[cfg(feature = "default")]
impl MsmqTransport {
    /// The one send: one message posted to the queue `target` names.
    fn post(&self, target: &str, outgoing: &transport::Outgoing<'_>) -> Result<()> {
        let url = queue_url(target)?;
        let composed = self.compose(&url, outgoing.len(), outgoing.key())?;
        let endpoint = Endpoint::parse(&url)?;
        let (request, body) = (&composed.request, composed.body(outgoing));
        let response = self.connections.exchange_from(
            &endpoint,
            self.timeout,
            Offer::Http11,
            request,
            &body,
        )?;
        if (200..300).contains(&response.status) {
            Ok(())
        } else {
            let detail = response
                .text()
                .map_or_else(|refused| refused.to_string(), str::to_string);
            Err(TransportError {
                message: format!("the queue answered {}: {detail}", response.status),
                retryable: http::status::retryable(response.status),
            })
        }
    }
}

#[cfg(feature = "default")]
impl MsmqTransport {
    /// Both ends on this machine: the queue's HTTP end on an ephemeral
    /// local port, the loopback timeout on both sides.
    #[must_use]
    pub fn loopback() -> Self {
        Self::new("127.0.0.1:0", "far").timing_out_after(LOOPBACK_TIMEOUT)
    }

    /// This transport's configuration in a fresh instance signing as
    /// `host` — its own message counter, as another node has.
    fn sibling(&self, host: &str) -> Self {
        let sibling = Self::new(self.bind.as_str(), host);
        match self.timeout {
            Some(timeout) => sibling.timing_out_after(timeout),
            None => sibling,
        }
    }
}

#[cfg(feature = "default")]
impl Loopback for MsmqTransport {
    fn arrival_identity(&self) -> ArrivalIdentity {
        http::server::REQUEST
    }

    fn ceiling(&self) -> Option<usize> {
        Some(ceiling())
    }

    fn far_end(&self) -> Result<Box<dyn FarEnd>> {
        let transport = self.sibling(&self.host);
        Ok(Box::new(Listening::new(
            move |listener: &TcpListener| transport.accept_one(listener),
            self.bind()?,
        )))
    }

    fn send_to(&self, address: &str, payload: &[u8]) -> Result<()> {
        self.sibling("near")
            .send(&format!("msmq://{address}/round-trip"), payload)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use transport::{Configured, socket};
    use xcore::settings::Applies;

    fn secs(n: u64) -> Duration {
        Duration::from_secs(n)
    }

    /// The POST `near` composes around `bytes`, its body whole, as it
    /// travels.
    fn composed(near: &MsmqTransport, url: &str, bytes: &[u8]) -> Result<Request> {
        let composed = near.compose(url, bytes.len(), None)?;
        let mut request = composed.request;
        request.body = [&composed.before[..], bytes, &composed.after[..]].concat();
        Ok(request)
    }

    #[test]
    fn msmq_declares_its_settings_and_reads_through_them() {
        use xcore::settings::Given;
        assert_eq!(MsmqTransport::SETTINGS.problems(), [] as [String; 0]);
        let given = [
            ("host".to_string(), Given::Text("node-a".to_string())),
            ("timeout".to_string(), Given::Text("10s".to_string())),
        ];
        let built = MsmqTransport::open("0.0.0.0:80", Applies::Send, &given).expect("built");
        assert_eq!(built.host, "node-a");
        assert_eq!(built.timeout, Some(Duration::from_secs(10)));
        let receiving =
            MsmqTransport::open("0.0.0.0:80", Applies::Receive, &given[1..]).expect("built");
        assert_eq!(receiving.bind, "0.0.0.0:80");
        let Err(refused) = MsmqTransport::open("0.0.0.0:80", Applies::Send, &given[1..]) else {
            panic!("a Send Location signs as a host");
        };
        assert!(refused.message.contains("\"host\""), "{refused}");
    }

    #[test]
    fn a_queue_entered_msmq_listens_at_its_authority_and_msmqs_never_in_the_clear() {
        let plain = MsmqTransport::open("msmq://127.0.0.1:0/orders", Applies::Receive, &[]);
        let (_, at) = plain.expect("built").bind().expect("listens");
        assert!(at.starts_with("127.0.0.1:"), "{at}");
        let secure = MsmqTransport::open("MSMQS://127.0.0.1:0/orders", Applies::Receive, &[]);
        let refused = secure
            .expect("built")
            .bind()
            .expect_err("no TLS termination yet");
        assert!(!refused.retryable, "{refused}");
        assert!(
            refused
                .message
                .contains("enter it as msmq://127.0.0.1:0/orders"),
            "{refused}"
        );
    }

    #[test]
    fn every_receive_takes_from_one_kept_listener_and_one_kept_connection() {
        let queue = MsmqTransport::new("127.0.0.1:0", "node-b").timing_out_after(secs(2));
        let address = queue.inbound.bound(|| queue.bind()).expect("bound");
        let target = format!("msmq://{address}/orders");
        let sender = std::thread::spawn(move || {
            let near = MsmqTransport::new("127.0.0.1:0", "node-a").timing_out_after(secs(2));
            for round in 0..5u8 {
                near.send(&target, &[round]).expect("sent");
            }
            near.connections.opened()
        });
        for round in 0..5u8 {
            let arrived = queue.receive().expect("received").remove(0);
            assert_eq!(arrived.taken().expect("taken").bytes, [round]);
        }
        assert_eq!(
            sender.join().expect("sender"),
            1,
            "one connection for every send"
        );
        assert_eq!(queue.inbound.open(), 1);
    }

    #[test]
    fn a_message_posted_to_the_queue_arrives_as_its_attachment() {
        let far_end = MsmqTransport::new("127.0.0.1:0", "node-b").timing_out_after(secs(2));
        let (listener, address) = far_end.bind().expect("binding");
        let sender = std::thread::spawn(move || {
            let near = MsmqTransport::new("127.0.0.1:0", "node-a").timing_out_after(secs(2));
            near.send(&format!("msmq://{address}/orders"), b"\x00order\r\n\xff")?;
            near.send(&format!("DIRECT=HTTP://{address}/msmq/invoices"), b"")
        });
        let first = far_end.accept_one(&listener).expect("the order");
        let second = far_end.accept_one(&listener).expect("the invoice");
        sender.join().expect("thread").expect("sending");
        assert_eq!(first.bytes, b"\x00order\r\n\xff");
        assert!(first.origin_uri.starts_with("msmq://127.0.0.1:"));
        assert!(
            first.origin_uri.ends_with("/orders#uuid:1@node-a"),
            "{}",
            first.origin_uri
        );
        assert_eq!(second.bytes, [] as [u8; 0]);
        assert!(second.origin_uri.ends_with("/invoices#uuid:2@node-a"));
    }

    #[test]
    fn the_sender_is_answered_200_when_accepted_503_when_failed_and_4xx_when_refused() {
        let queue = MsmqTransport::new("127.0.0.1:0", "node-b").timing_out_after(secs(2));
        let address = queue.inbound.bound(|| queue.bind()).expect("bound");
        let target = format!("msmq://{address}/orders");
        let sender = std::thread::spawn(move || {
            let near = MsmqTransport::new("127.0.0.1:0", "node-a").timing_out_after(secs(2));
            let failed = near.send(&target, b"first try");
            let accepted = near.send(&target, b"second try");
            let refused = near.send(&target, b"third try");
            (failed, accepted, refused)
        });
        let first = queue.receive().expect("first").remove(0);
        assert!(first.defers(), "the sender waits for the verdict");
        first.failed().expect("answered");
        let second = queue.receive().expect("second").remove(0);
        assert_eq!(second.taken().expect("taken").bytes, b"second try");
        let third = queue.receive().expect("third").remove(0);
        third
            .refused(transport::Refusal::Forbidden)
            .expect("answered");
        let (failed, accepted, refused) = sender.join().expect("thread");
        let failed = failed.expect_err("503");
        assert!(
            failed.retryable && failed.message.contains("503"),
            "{failed}"
        );
        accepted.expect("200");
        let refused = refused.expect_err("403");
        assert!(!refused.retryable, "not sent again: {refused}");
        assert!(refused.message.contains("403"), "{refused}");
    }

    #[test]
    fn what_is_not_an_srmp_message_is_answered_400_and_refused() {
        let far_end = MsmqTransport::new("127.0.0.1:0", "node-b").timing_out_after(secs(2));
        let (listener, address) = far_end.bind().expect("binding");
        let sender = std::thread::spawn(move || {
            http::HttpTransport::new("127.0.0.1:0")
                .send(&format!("http://{address}/msmq/orders"), b"<order/>")
        });
        let refused = far_end.accept_one(&listener).expect_err("not multipart");
        assert!(!refused.retryable);
        assert!(refused.message.contains("multipart/related"), "{refused}");
        let sent = sender.join().expect("thread").expect_err("answered 400");
        assert!(sent.message.contains("400"), "{sent}");
    }

    #[test]
    fn an_envelope_that_is_not_utf_8_is_refused_and_never_read_lossily() {
        let near = MsmqTransport::new("127.0.0.1:0", "node-a");
        let mut request = composed(&near, "http://node-b/msmq/orders", b"\xff").expect("composed");
        let at = request
            .body
            .windows(8)
            .position(|window| window == b"<action>")
            .expect("an action");
        request.body.insert(at + 8, 0xfe);
        let refused = take(&request).expect_err("not UTF-8");
        assert!(!refused.retryable);
        assert!(refused.message.contains("not UTF-8"), "{refused}");
    }

    #[test]
    fn a_target_is_read_in_each_of_the_three_forms() {
        assert_eq!(
            queue_url("msmq://node-b:8080/orders").expect("url"),
            "http://node-b:8080/msmq/orders"
        );
        assert_eq!(
            queue_url("DIRECT=HTTP://node-b/msmq/orders").expect("url"),
            "http://node-b/msmq/orders"
        );
        assert_eq!(
            queue_url("http://node-b/msmq/orders").expect("url"),
            "http://node-b/msmq/orders"
        );
        assert!(queue_url("msmq://node-b").is_err(), "no queue");
        assert!(queue_url("tcp://node-b/orders").is_err(), "not MSMQ");
        assert!(
            queue_url("http://node-b/orders").is_err(),
            "not under /msmq/"
        );
    }

    #[test]
    fn a_guarded_target_is_written_as_https_in_each_of_the_three_forms() {
        for target in [
            "msmqs://node-b:8443/orders",
            "https://node-b:8443/msmq/orders",
            "DIRECT=HTTPS://node-b:8443/msmq/orders",
            "direct=https://node-b:8443/msmq/orders",
        ] {
            assert_eq!(
                queue_url(target).expect(target),
                "https://node-b:8443/msmq/orders",
                "{target}"
            );
        }
        assert!(queue_url("msmqs://node-b").is_err(), "no queue");
        let near = MsmqTransport::new("127.0.0.1:0", "node-a");
        let request =
            composed(&near, "https://node-b:8443/msmq/orders", b"fits").expect("composed");
        assert_eq!(request.header_value("Host"), Some("node-b:8443"));
        assert_eq!(request.path, "/msmq/orders");
    }

    #[test]
    fn a_guarded_queue_is_carried_to_the_endpoint_rather_than_sent_in_the_clear() {
        use std::io::Read;
        // A listener that reads what reaches it and never speaks, so the
        // promise is checked on the wire and not by which features this
        // build happens to hold: whether TLS is compiled in is http's
        // feature, which another crate in the same build may turn on while
        // msmq's own stays off. Where TLS is in, the sender begins a
        // handshake and waits it out; where it is not, https is refused on
        // the open socket. Either way the order never reaches the wire in
        // the clear, and that is what is asserted.
        let (listener, address) = socket::bind_tcp("127.0.0.1:0").expect("bind");
        let far_end = std::thread::spawn(move || {
            let (mut connection, _) =
                socket::accept_tcp(&listener, Some(secs(2))).expect("the sender connects");
            // Read until the sender hangs up, or until the read timeout,
            // which guards against a sender that never does; what was read
            // before either is kept.
            let mut heard = Vec::new();
            let _ = connection.read_to_end(&mut heard);
            heard
        });
        let near = MsmqTransport::new("127.0.0.1:0", "node-a").timing_out_after(secs(1));
        let failure = near
            .send(&format!("msmqs://{address}/orders"), b"<order/>")
            .expect_err("no handshake");
        // The sender's connection closes with it, so the far end's read
        // ends now rather than at its timeout.
        drop(near);
        let heard = far_end.join().expect("the far end");
        let reached = |needle: &[u8]| heard.windows(needle.len()).any(|window| window == needle);
        assert!(
            !reached(b"<order/>"),
            "the order was sent in the clear: {failure}"
        );
        assert!(
            !reached(b"POST /msmq/orders HTTP/1.1"),
            "a request was sent in the clear: {failure}"
        );
        // A TLS client's first record is a handshake (content type 22);
        // nothing at all reaches the wire where https was refused.
        assert!(
            heard.first().is_none_or(|&first| first == 22),
            "what reached the endpoint is not a TLS handshake: {heard:?}"
        );
        // Where msmq's own tls feature is on, it turns http's on too, so
        // https is never refused there. Where it is off, the refusal and
        // the handshake that never completed are both correct.
        #[cfg(feature = "tls")]
        assert!(
            !failure.message.contains("no tls feature"),
            "refused in a build with tls: {failure}"
        );
    }

    #[test]
    fn a_stream_over_the_ceiling_is_refused_before_a_request_is_formed() {
        let near = MsmqTransport::new("127.0.0.1:0", "node-a");
        let error = near
            .compose("http://node-b/msmq/orders", ceiling() + 1, None)
            .expect_err("over");
        assert!(!error.retryable);
        assert!(error.message.contains("4194304"), "{error}");
        let request = composed(&near, "http://node-b/msmq/orders", b"fits").expect("fits");
        assert_eq!(request.header_value("Host"), Some("node-b"));
        assert_eq!(request.path, "/msmq/orders");
        assert_eq!(near.name(), "msmq");
        assert_eq!(near.directions(), Directions::BOTH);
        assert!(near.claims().is_none(), "the receipt is the 200");
    }

    /// The payloads an attachment must carry whole, and one at the brim.
    fn edge_payloads() -> Vec<(&'static str, Vec<u8>)> {
        vec![
            ("empty", Vec::new()),
            ("one byte", vec![0x2a]),
            ("every byte", (0..=255).collect()),
            ("nul run", vec![0; 512]),
            ("high bytes", vec![0xff; 512]),
            ("crlf storm", b"\r\n".repeat(400)),
            ("the brim", vec![b'm'; ceiling()]),
        ]
    }

    #[test]
    fn a_loopback_round_posts_one_message_and_takes_it_at_the_queue() {
        let msmq = MsmqTransport::loopback();
        let arrived = msmq.round(b"\x00order\r\n\xff").expect("round");
        assert_eq!(arrived.bytes, b"\x00order\r\n\xff");
        assert!(arrived.origin_uri.starts_with("msmq://127.0.0.1:"));
        assert!(
            arrived.origin_uri.ends_with("/round-trip#uuid:1@near"),
            "{}",
            arrived.origin_uri
        );
        assert_eq!(msmq.name(), "msmq");
        assert!(msmq.refuses(&[0, 0xff]).is_none(), "bytes are bytes");
    }

    #[test]
    fn the_loopback_returns_the_edge_payloads_whole_and_refuses_over_the_brim() {
        let msmq = MsmqTransport::loopback();
        assert_eq!(msmq.ceiling(), Some(4 * 1024 * 1024));
        for (name, payload) in edge_payloads() {
            let arrived = msmq.round(&payload).expect(name);
            assert_eq!(arrived.bytes, payload, "{name}");
        }
        let over = vec![b'm'; ceiling() + 1];
        let failure = msmq.round(&over).expect_err("over the brim");
        assert!(failure.message.starts_with("send failed:"), "{failure}");
        assert!(failure.message.contains("4194304"), "{failure}");
    }
}
