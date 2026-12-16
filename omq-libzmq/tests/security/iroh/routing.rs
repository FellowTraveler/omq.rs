use super::*;

const ZMQ_ROUTER: i32 = 6;

const HANDOVER: i32 = 56;
const MANDATORY: i32 = 33;
const PROBE: i32 = 51;

fn peer(ctx: *mut c_void, kind: i32) -> *mut c_void {
    let socket = zmq_socket(ctx, kind);
    helpers::set_timeouts(socket, 1000);
    for (option, value) in [(ZMQ_LINGER, 0), (DISCOVERY, 0), (RELAY_MODE, 0), (18, -1)] {
        helpers::set_int_opt(socket, option, value);
    }
    set_bytes(socket, SECRET, &[44; 32]);
    socket
}

fn message(router: *mut c_void, dealer: *mut c_void, body: &[u8]) {
    send_multipart(dealer, &[body]);
    assert_eq!(
        recv_multipart(router),
        vec![b"same".to_vec(), body.to_vec()]
    );
}

#[test]
fn router_handover_defaults_to_same_principal_and_can_be_disabled() {
    for handover in [false, true] {
        let ctx = zmq_ctx_new();
        let router = peer(ctx, ZMQ_ROUTER);
        assert_eq!(get_i32(router, HANDOVER), 1);
        helpers::set_int_opt(router, HANDOVER, i32::from(handover));
        assert_eq!(zmq_bind(router, c"iroh://*/routing".as_ptr()), 0);
        let address = helpers::last_endpoint(router);
        let first = peer(ctx, ZMQ_DEALER);
        set_bytes(first, ZMQ_IDENTITY, b"same");
        assert_eq!(zmq_connect(first, address.as_ptr()), 0);
        message(router, first, b"first");
        let second = peer(ctx, ZMQ_DEALER);
        set_bytes(second, ZMQ_IDENTITY, b"same");
        assert_eq!(zmq_connect(second, address.as_ptr()), 0);
        if handover {
            send_multipart(second, &[b"second"]);
            assert_eq!(
                recv_multipart(router),
                vec![b"same".to_vec(), b"second".to_vec()]
            );
        } else {
            send_before_rejection(second, b"second");
            let mut buffer = [0; 32];
            assert_eq!(
                zmq_recv(router, buffer.as_mut_ptr().cast(), buffer.len(), 0),
                -1
            );
            assert_eq!(omq_zmq::zmq_errno(), libc::EAGAIN);
        }
        send_multipart(router, &[b"same", b"reply"]);
        assert_eq!(
            recv_multipart(if handover { second } else { first }),
            vec![b"reply".to_vec()]
        );
        for socket in [first, second, router] {
            assert_eq!(zmq_close(socket), 0);
        }
        assert_eq!(zmq_ctx_term(ctx), 0);
    }
}

#[test]
fn probe_precedes_application_data_and_mandatory_rejects_unknown_routes() {
    for endpoint in [c"iroh://*/probe", c"inproc://probe", c"tcp://127.0.0.1:*"] {
        check_probe(endpoint);
    }
}

fn check_probe(endpoint: &std::ffi::CStr) {
    let ctx = zmq_ctx_new();
    let router = peer(ctx, ZMQ_ROUTER);
    helpers::set_int_opt(router, MANDATORY, 1);
    assert_eq!(zmq_bind(router, endpoint.as_ptr()), 0);
    let dealer = peer(ctx, ZMQ_DEALER);
    set_bytes(dealer, ZMQ_IDENTITY, b"same");
    helpers::set_int_opt(dealer, PROBE, 1);
    assert_eq!(
        zmq_connect(dealer, helpers::last_endpoint(router).as_ptr()),
        0
    );
    send_multipart(dealer, &[b"after probe"]);
    assert_eq!(recv_multipart(router), vec![b"same".to_vec(), vec![]]);
    assert_eq!(
        recv_multipart(router),
        vec![b"same".to_vec(), b"after probe".to_vec()]
    );
    assert_eq!(
        zmq_send(router, b"unknown".as_ptr().cast(), 7, ZMQ_SNDMORE),
        7
    );
    assert_eq!(zmq_send(router, b"body".as_ptr().cast(), 4, 0), -1);
    assert_eq!(omq_zmq::zmq_errno(), libc::EHOSTUNREACH);
    assert_eq!(zmq_close(dealer), 0);
    assert_eq!(zmq_close(router), 0);
    assert_eq!(zmq_ctx_term(ctx), 0);
}
