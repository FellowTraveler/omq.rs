use super::*;

#[path = "iroh/monitor.rs"]
mod monitor;
#[path = "iroh/queues.rs"]
mod queues;
#[path = "iroh/routing.rs"]
mod routing;
#[path = "iroh/tracing.rs"]
mod tracing;

const SECRET: i32 = 1100;
const PUBLIC: i32 = 1101;
const DISCOVERY: i32 = 1102;
const RELAY_MODE: i32 = 1103;

fn sockets(ctx: *mut c_void, enforce: bool) -> (*mut c_void, *mut c_void, [u8; 32], Vec<u8>) {
    let pull = zmq_socket(ctx, ZMQ_PULL);
    let push = zmq_socket(ctx, ZMQ_PUSH);
    for socket in [pull, push] {
        helpers::set_timeouts(socket, 3000);
        helpers::set_int_opt(socket, ZMQ_LINGER, 0);
        helpers::set_int_opt(socket, DISCOVERY, 0);
        helpers::set_int_opt(socket, RELAY_MODE, 0);
        assert_eq!(
            zmq_setsockopt(socket, SECRET, [33_u8; 32].as_ptr().cast(), 32),
            0
        );
    }
    helpers::set_int_opt(pull, ZMQ_ZAP_ENFORCE_DOMAIN, i32::from(enforce));
    set_bytes(pull, ZMQ_IDENTITY, b"listener");
    set_bytes(push, ZMQ_IDENTITY, b"untrusted-alias");
    let mut key = [0_u8; 32];
    let mut len = key.len();
    assert_eq!(
        zmq_getsockopt(push, PUBLIC, key.as_mut_ptr().cast(), &raw mut len),
        0
    );
    let mut z85 = [0_u8; 41];
    len = z85.len();
    assert_eq!(
        zmq_getsockopt(push, PUBLIC, z85.as_mut_ptr().cast(), &raw mut len),
        0
    );
    (pull, push, key, z85[..40].to_vec())
}

fn exchange(
    pull: *mut c_void,
    push: *mut c_void,
    user: &[u8],
    address: &[u8],
    role: Option<&[u8]>,
) {
    assert_eq!(
        zmq_bind(pull, c"iroh://*/c-auth".as_ptr()),
        0,
        "errno={}",
        omq_zmq::zmq_errno()
    );
    assert_eq!(zmq_connect(push, helpers::last_endpoint(pull).as_ptr()), 0);
    send_multipart(push, &[b"first", b"second"]);
    for expected in [b"first".as_slice(), b"second".as_slice()] {
        let mut message = ZmqMsg::new();
        assert!(
            zmq_msg_recv(message.0.as_mut_ptr().cast(), pull, 0) >= 0,
            "errno={}",
            omq_zmq::zmq_errno()
        );
        assert_eq!(msg_bytes(&mut message), expected);
        assert_eq!(msg_property(&message, c"User-Id").as_deref(), Some(user));
        assert_eq!(msg_property(&message, c"Role").as_deref(), role);
        assert_eq!(
            msg_property(&message, c"Peer-Address").as_deref(),
            Some(address)
        );
        assert_eq!(zmq_msg_close(message.0.as_mut_ptr().cast()), 0);
    }
}

#[test]
fn zap_receives_empty_domain_and_verified_key_and_tags_every_frame() {
    let ctx = zmq_ctx_new();
    let (pull, push, key, address) = sockets(ctx, true);
    let expected_address = address.clone();
    let zap = start_zap_handler(ctx, ZMQ_REP, move |request| {
        assert_eq!(request.len(), 7);
        assert_eq!(request[0], b"1.0");
        assert_eq!(request[2], [] as [u8; 0]);
        assert_eq!(request[3], expected_address);
        assert_eq!(request[4], b"listener");
        assert_eq!(request[5], b"IROH");
        assert_eq!(request[6], key);
        vec![
            b"1.0".to_vec(),
            request[1].clone(),
            b"200".to_vec(),
            b"OK".to_vec(),
            b"alice".to_vec(),
            b"\x04Role\x00\x00\x00\x05admin".to_vec(),
        ]
    });
    exchange(pull, push, b"alice", &address, Some(b"admin"));
    zap.join().unwrap();
    assert_eq!(zmq_close(push), 0);
    assert_eq!(zmq_close(pull), 0);
    assert_eq!(zmq_ctx_term(ctx), 0);
}

#[test]
fn no_zap_handler_still_exposes_verified_address_and_empty_user() {
    let ctx = zmq_ctx_new();
    let (pull, push, _, address) = sockets(ctx, false);
    exchange(pull, push, b"", &address, None);
    assert_eq!(zmq_close(push), 0);
    assert_eq!(zmq_close(pull), 0);
    assert_eq!(zmq_ctx_term(ctx), 0);
}

fn expect_denied(pull: *mut c_void, push: *mut c_void) {
    helpers::set_int_opt(pull, ZMQ_RCVTIMEO, 300);
    assert_eq!(zmq_bind(pull, c"iroh://*/deny".as_ptr()), 0);
    assert_eq!(zmq_connect(push, helpers::last_endpoint(pull).as_ptr()), 0);
    send_before_rejection(push, b"denied");
    let mut buf = [0u8; 16];
    assert_eq!(zmq_recv(pull, buf.as_mut_ptr().cast(), buf.len(), 0), -1);
    assert_eq!(omq_zmq::zmq_errno(), libc::EAGAIN);
}

#[test]
fn enforce_rejects_when_no_zap_handler_is_bound() {
    let ctx = zmq_ctx_new();
    let (pull, push, _, _) = sockets(ctx, true);
    expect_denied(pull, push);
    assert_eq!(zmq_close(push), 0);
    assert_eq!(zmq_close(pull), 0);
    assert_eq!(zmq_ctx_term(ctx), 0);
}

#[test]
fn every_non_success_zap_status_rejects() {
    for status in [b"300", b"400", b"500"] {
        let ctx = zmq_ctx_new();
        let (pull, push, _, _) = sockets(ctx, true);
        let zap = start_zap_handler(ctx, ZMQ_REP, move |request| {
            vec![
                b"1.0".to_vec(),
                request[1].clone(),
                status.to_vec(),
                b"Rejected".to_vec(),
                vec![],
                vec![],
            ]
        });
        expect_denied(pull, push);
        zap.join().unwrap();
        assert_eq!(zmq_close(push), 0);
        assert_eq!(zmq_close(pull), 0);
        assert_eq!(zmq_ctx_term(ctx), 0);
    }
}

#[test]
fn plain_server_settings_do_not_replace_iroh_transport_authentication() {
    let ctx = zmq_ctx_new();
    let (pull, push, _, address) = sockets(ctx, false);
    helpers::set_int_opt(pull, ZMQ_PLAIN_SERVER, 1);
    exchange(pull, push, b"", &address, None);
    assert_eq!(zmq_bind(pull, c"tcp://127.0.0.1:0".as_ptr()), -1);
    assert_eq!(omq_zmq::zmq_errno(), libc::EINVAL);
    assert_eq!(zmq_close(push), 0);
    assert_eq!(zmq_close(pull), 0);
    assert_eq!(zmq_ctx_term(ctx), 0);
}

#[test]
fn incomplete_curve_settings_are_ignored_only_for_iroh() {
    let ctx = zmq_ctx_new();
    let (pull, push, _, address) = sockets(ctx, false);
    set_bytes(push, ZMQ_CURVE_PUBLICKEY, &[18; 32]);
    set_bytes(push, ZMQ_CURVE_SECRETKEY, &[19; 32]);
    set_bytes(push, ZMQ_CURVE_SERVERKEY, &[20; 32]);
    exchange(pull, push, b"", &address, None);
    assert_eq!(zmq_connect(push, c"tcp://127.0.0.1:1".as_ptr()), -1);
    assert_eq!(omq_zmq::zmq_errno(), libc::EINVAL);
    assert_eq!(zmq_close(push), 0);
    assert_eq!(zmq_close(pull), 0);
    assert_eq!(zmq_ctx_term(ctx), 0);
}

#[test]
fn zap_request_ids_increase_across_connections_in_one_context() {
    let ctx = zmq_ctx_new();
    let context = ctx as usize;
    let (ready_tx, ready_rx) = std::sync::mpsc::sync_channel(1);
    let handler = std::thread::spawn(move || {
        let zap = zmq_socket(context as *mut c_void, ZMQ_REP);
        helpers::set_timeouts(zap, 5000);
        assert_eq!(zmq_bind(zap, c"inproc://zeromq.zap.01".as_ptr()), 0);
        ready_tx.send(()).unwrap();
        let mut ids = Vec::new();
        for _ in 0..2 {
            let request = recv_multipart(zap);
            ids.push(
                std::str::from_utf8(&request[1])
                    .unwrap()
                    .parse::<u64>()
                    .unwrap(),
            );
            send_multipart(zap, &[b"1.0", &request[1], b"200", b"OK", b"counter", b""]);
        }
        assert_eq!(zmq_close(zap), 0);
        ids
    });
    ready_rx.recv().unwrap();
    for _ in 0..2 {
        let (pull, push, _, address) = sockets(ctx, true);
        exchange(pull, push, b"counter", &address, None);
        assert_eq!(zmq_close(push), 0);
        assert_eq!(zmq_close(pull), 0);
    }
    let ids = handler.join().unwrap();
    assert!(ids[1] > ids[0]);
    assert_eq!(zmq_ctx_term(ctx), 0);
}
