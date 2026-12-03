//! A Message as large as MSMQ carries — its ceiling, four mebibytes, many
//! times a chunk's size — is posted as one message, its attachment written
//! between the envelope and the closing delimiter as it is read: the POST
//! carries the envelope, the whole Message and the delimiter, framed by
//! their length before the first byte, and what the send held stays a few
//! pieces of it (open problem 38, 2026-12-02; the runtime's byte budget
//! charges a send that streams six chunks, not the Message). That the
//! attachment arrives as it was sent is the loopback rounds' (`lib.rs`).
//!
//! One test in a program of its own: the allocator's count is the whole
//! process's, so nothing runs beside it.

use transport::Transport;
use transport::loopback::LOOPBACK_TIMEOUT;
use transport::{Configured, Outgoing};
use xmip_core_transport_msmq::{MsmqTransport, ceiling};

#[global_allocator]
static HELD: xcore::held::Counted = xcore::held::Counted;

/// What the send, its connection and the far end may hold together,
/// however long the Message: a few pieces, the envelope and their buffers.
const BOUND: usize = 1024 * 1024;

#[test]
fn a_message_at_msmq_s_ceiling_is_posted_as_it_is_read_in_bounded_memory() {
    let length = ceiling() as u64;
    let mut queue = String::new();
    let sent = http::fixture::sent(length, |address, outgoing| {
        let transport =
            MsmqTransport::new("127.0.0.1:0", "near").timing_out_after(LOOPBACK_TIMEOUT);
        assert!(!transport.sending().gathered(), "{:?}", transport.sending());
        queue = format!("http://{address}/msmq/orders");
        transport.send_from(&format!("msmq://{address}/orders"), outgoing)
    });
    println!(
        "msmq: {length} bytes posted, {} bytes held at most",
        sent.held
    );
    // The same Message composed by a sender of the same name and count, to
    // the same queue: what goes around the attachment is as long.
    let around = MsmqTransport::new("127.0.0.1:0", "near")
        .compose(&queue, ceiling(), None)
        .expect("composed");
    let empty = Outgoing::held(b"");
    let framing = http::endpoint::Body::length(&around.body(&empty));
    let drained = &sent.drained;
    assert_eq!(
        (
            drained.request.method.as_str(),
            drained.request.path.as_str()
        ),
        ("POST", "/msmq/orders")
    );
    assert_eq!(
        drained.length,
        length + framing,
        "the envelope, the whole Message and the closing delimiter"
    );
    assert_eq!(sent.opens, 1, "read once");
    assert!(
        sent.held < BOUND,
        "{} bytes held while {length} were sent",
        sent.held
    );
}
