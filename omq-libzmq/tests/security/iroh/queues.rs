use super::*;
use std::ffi::CString;

const IMMEDIATE: i32 = 39;
const SNDHWM: i32 = 23;
const DONTWAIT: i32 = 1;
const SNDBUF: i32 = 11;
const RCVBUF: i32 = 12;

#[test]
fn buffer_snapshots_carry_large_multipart_frames_after_socket_options_change() {
    for network in [false, true] {
        let ctx = zmq_ctx_new();
        let (pull, push, _, _) = sockets(ctx, false);
        if network {
            set_bytes(push, SECRET, &[34; 32]);
        }
        for socket in [pull, push] {
            helpers::set_timeouts(socket, 10_000);
            helpers::set_int_opt(socket, DISCOVERY, if network { 2 } else { 0 });
            helpers::set_int_opt(socket, SNDBUF, 4096);
            helpers::set_int_opt(socket, RCVBUF, 2048);
        }
        assert_eq!(zmq_bind(pull, c"iroh://*/buffer-snapshot".as_ptr()), 0);
        assert_eq!(zmq_connect(push, helpers::last_endpoint(pull).as_ptr()), 0);
        for socket in [pull, push] {
            helpers::set_int_opt(socket, SNDBUF, 1);
            helpers::set_int_opt(socket, RCVBUF, 1);
        }
        let payload = vec![73; 80_000];
        for _ in 0..3 {
            send_multipart(push, &[b"", &payload, b"tail"]);
            for (part, more) in [(b"".as_slice(), 1), (payload.as_slice(), 1), (b"tail", 0)] {
                let mut message = ZmqMsg::new();
                assert_eq!(
                    zmq_msg_recv(message.0.as_mut_ptr().cast(), pull, 0),
                    i32::try_from(part.len()).unwrap()
                );
                assert_eq!(msg_bytes(&mut message), part);
                assert_eq!(get_i32(pull, ZMQ_RCVMORE), more);
                assert_eq!(zmq_msg_close(message.0.as_mut_ptr().cast()), 0);
            }
        }
        assert_eq!(zmq_close(push), 0);
        assert_eq!(zmq_close(pull), 0);
        assert_eq!(zmq_ctx_term(ctx), 0);
    }
}

fn send_now(socket: *mut c_void, body: &[u8]) -> i32 {
    zmq_send(socket, body.as_ptr().cast(), body.len(), DONTWAIT)
}

#[test]
fn connect_before_bind_obeys_immediate_and_bounds_the_pre_ready_queue() {
    for immediate in [false, true] {
        let ctx = zmq_ctx_new();
        let (pull, push, _, key) = sockets(ctx, false);
        helpers::set_int_opt(push, IMMEDIATE, i32::from(immediate));
        helpers::set_int_opt(push, SNDHWM, 2);
        let endpoint = CString::new(format!(
            "iroh://{}/queued",
            std::str::from_utf8(&key).unwrap()
        ))
        .unwrap();
        assert_eq!(zmq_connect(push, endpoint.as_ptr()), 0);
        if immediate {
            assert_eq!(send_now(push, b"first"), -1);
            assert_eq!(omq_zmq::zmq_errno(), libc::EAGAIN);
        } else {
            assert_eq!(send_now(push, b"first"), 5);
            assert_eq!(send_now(push, b"second"), 6);
            assert_eq!(send_now(push, b"full"), -1);
            assert_eq!(omq_zmq::zmq_errno(), libc::EAGAIN);
        }
        assert_eq!(zmq_bind(pull, c"iroh://*/queued".as_ptr()), 0);
        if immediate {
            send_multipart(push, &[b"first"]);
        }
        assert_eq!(recv_multipart(pull), vec![b"first".to_vec()]);
        if !immediate {
            assert_eq!(recv_multipart(pull), vec![b"second".to_vec()]);
        }
        assert_eq!(zmq_close(push), 0);
        assert_eq!(zmq_close(pull), 0);
        assert_eq!(zmq_ctx_term(ctx), 0);
    }
}

#[test]
fn finite_linger_bounds_context_termination_with_an_unbound_iroh_peer() {
    let ctx = zmq_ctx_new();
    let (pull, push, _, key) = sockets(ctx, false);
    helpers::set_int_opt(push, ZMQ_LINGER, 150);
    let endpoint = CString::new(format!(
        "iroh://{}/absent",
        std::str::from_utf8(&key).unwrap()
    ))
    .unwrap();
    assert_eq!(zmq_connect(push, endpoint.as_ptr()), 0);
    assert_eq!(send_now(push, b"queued"), 6);
    assert_eq!(zmq_close(pull), 0);
    let start = std::time::Instant::now();
    assert_eq!(zmq_close(push), 0);
    assert_eq!(zmq_ctx_term(ctx), 0);
    assert!(start.elapsed() >= std::time::Duration::from_millis(100));
    assert!(start.elapsed() < std::time::Duration::from_secs(3));
}
