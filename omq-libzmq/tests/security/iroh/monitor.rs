use super::*;

#[test]
fn handshake_stop_prevents_retries_after_a_silent_tcp_peer() {
    for stop in [false, true] {
        check_handshake_stop(stop);
    }
}

fn check_handshake_stop(stop: bool) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address =
        std::ffi::CString::new(format!("tcp://{}", listener.local_addr().unwrap())).unwrap();
    let peer = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        stream
            .set_read_timeout(Some(std::time::Duration::from_secs(3)))
            .unwrap();
        let mut greeting = Vec::new();
        std::io::Read::read_to_end(&mut stream, &mut greeting).unwrap();
        assert_eq!(greeting.first(), Some(&0xff));
    });
    let ctx = zmq_ctx_new();
    let push = zmq_socket(ctx, ZMQ_PUSH);
    helpers::set_int_opt(push, ZMQ_LINGER, 0);
    helpers::set_int_opt(push, 18, 20); // ZMQ_RECONNECT_IVL
    helpers::set_int_opt(push, 66, 100); // ZMQ_HANDSHAKE_IVL
    helpers::set_int_opt(push, 109, if stop { 2 } else { 0 }); // ZMQ_RECONNECT_STOP
    let monitor = monitor_socket(ctx, push, c"inproc://handshake-stop", 0x2004);
    assert_eq!(zmq_connect(push, address.as_ptr()), 0);
    let failed = recv_multipart(monitor);
    assert_eq!(
        u16::from_le_bytes(failed[0][..2].try_into().unwrap()),
        0x2000
    );
    peer.join().unwrap();
    if stop {
        helpers::set_timeouts(monitor, 200);
        let mut event = [0_u8; 64];
        assert_eq!(
            zmq_recv(monitor, event.as_mut_ptr().cast(), event.len(), 0),
            -1
        );
        assert_eq!(omq_zmq::zmq_errno(), libc::EAGAIN);
    } else {
        let retry = recv_multipart(monitor);
        assert_eq!(
            u16::from_le_bytes(retry[0][..2].try_into().unwrap()),
            0x0004
        );
    }
    for socket in [push, monitor] {
        assert_eq!(zmq_close(socket), 0);
    }
    assert_eq!(zmq_ctx_term(ctx), 0);
}

#[test]
fn monitor_resumes_after_a_burst_overflows_its_broadcast_buffer() {
    let ctx = zmq_ctx_new();
    let (pull, push, _, _) = sockets(ctx, false);
    assert_eq!(zmq_bind(pull, c"iroh://*/lagged".as_ptr()), 0);
    assert_eq!(
        omq_zmq::zmq_socket_monitor(push, c"inproc://lagged-monitor".as_ptr(), 0xffff),
        0
    );
    // No receiving PAIR yet: forwarding the first event blocks while the
    // bounded native broadcast buffer fills with subsequent bind failures.
    for _ in 0..1024 {
        assert_eq!(zmq_bind(push, c"iroh://*/lagged".as_ptr()), -1);
        assert_eq!(omq_zmq::zmq_errno(), libc::EADDRINUSE);
    }
    assert_eq!(zmq_bind(push, c"iroh://*/after-lag".as_ptr()), 0);
    let endpoint = helpers::last_endpoint(push);
    assert_eq!(omq_zmq::zmq_unbind(push, endpoint.as_ptr()), 0);
    let monitor = zmq_socket(ctx, 0);
    helpers::set_timeouts(monitor, 3000);
    helpers::set_int_opt(monitor, ZMQ_LINGER, 0);
    assert_eq!(zmq_connect(monitor, c"inproc://lagged-monitor".as_ptr()), 0);
    loop {
        let event = recv_multipart(monitor);
        if u16::from_le_bytes(event[0][..2].try_into().unwrap()) == 0x0080 {
            assert_eq!(event[1], endpoint.to_bytes());
            break;
        }
    }
    for socket in [pull, push, monitor] {
        assert_eq!(zmq_close(socket), 0);
    }
    assert_eq!(zmq_ctx_term(ctx), 0);
}

#[test]
fn outgoing_iroh_close_and_disconnect_report_the_connected_endpoint() {
    for close_socket in [false, true] {
        let ctx = zmq_ctx_new();
        let (pull, push, _, _) = sockets(ctx, false);
        let monitor = monitor_socket(ctx, push, c"inproc://outgoing-closed", 0x0080);
        assert_eq!(zmq_bind(pull, c"iroh://*/outgoing-close".as_ptr()), 0);
        let endpoint = helpers::last_endpoint(pull);
        assert_eq!(zmq_connect(push, endpoint.as_ptr()), 0);
        send_multipart(push, &[b"connected"]);
        assert_eq!(recv_multipart(pull), vec![b"connected".to_vec()]);
        assert_eq!(
            if close_socket {
                zmq_close(push)
            } else {
                omq_zmq::zmq_disconnect(push, endpoint.as_ptr())
            },
            0
        );
        let event = recv_multipart(monitor);
        assert_eq!(
            u16::from_le_bytes(event[0][..2].try_into().unwrap()),
            0x0080
        );
        assert_eq!(event[1], endpoint.to_bytes());
        if !close_socket {
            assert_eq!(zmq_close(push), 0);
        }
        for socket in [pull, monitor] {
            assert_eq!(zmq_close(socket), 0);
        }
        assert_eq!(zmq_ctx_term(ctx), 0);
    }
}

#[test]
fn duplicate_bind_and_unbind_report_failure_and_closed_with_canonical_addresses() {
    for close_socket in [false, true] {
        bind_and_close_events(close_socket);
    }
}

fn bind_and_close_events(close_socket: bool) {
    let ctx = zmq_ctx_new();
    let (pull, push, _, _) = sockets(ctx, false);
    let failed = monitor_socket(ctx, push, c"inproc://bind-failed", 0x0010);
    let closed = monitor_socket(ctx, pull, c"inproc://bind-closed", 0x0080);
    assert_eq!(zmq_bind(pull, c"iroh://*/bind-events".as_ptr()), 0);
    let endpoint = helpers::last_endpoint(pull);
    assert_eq!(zmq_bind(push, c"iroh://*/bind-events".as_ptr()), -1);
    assert_eq!(omq_zmq::zmq_errno(), libc::EADDRINUSE);
    let event = recv_multipart(failed);
    assert_eq!(
        u16::from_le_bytes(event[0][..2].try_into().unwrap()),
        0x0010
    );
    assert_eq!(
        i32::from_le_bytes(event[0][2..].try_into().unwrap()),
        libc::EADDRINUSE
    );
    assert_eq!(event[1], endpoint.to_bytes());
    assert_eq!(
        if close_socket {
            zmq_close(pull)
        } else {
            omq_zmq::zmq_unbind(pull, endpoint.as_ptr())
        },
        0
    );
    let event = recv_multipart(closed);
    assert_eq!(
        u16::from_le_bytes(event[0][..2].try_into().unwrap()),
        0x0080
    );
    assert_eq!(event[1], endpoint.to_bytes());
    for socket in [push, failed, closed] {
        assert_eq!(zmq_close(socket), 0);
    }
    if !close_socket {
        assert_eq!(zmq_close(pull), 0);
    }
    assert_eq!(zmq_ctx_term(ctx), 0);
}

fn monitor_socket(
    ctx: *mut c_void,
    socket: *mut c_void,
    name: &std::ffi::CStr,
    mask: i32,
) -> *mut c_void {
    assert_eq!(omq_zmq::zmq_socket_monitor(socket, name.as_ptr(), mask), 0);
    let monitor = zmq_socket(ctx, 0);
    helpers::set_timeouts(monitor, 3000);
    helpers::set_int_opt(monitor, ZMQ_LINGER, 0);
    assert_eq!(zmq_connect(monitor, name.as_ptr()), 0);
    monitor
}

fn public_uri(socket: *mut c_void, service: &str) -> String {
    let mut key = [0_u8; 41];
    let mut length = key.len();
    assert_eq!(
        zmq_getsockopt(socket, PUBLIC, key.as_mut_ptr().cast(), &raw mut length),
        0
    );
    format!(
        "iroh://{}/{service}",
        std::str::from_utf8(&key[..40]).unwrap()
    )
}

#[test]
fn network_lifecycle_events_use_the_remote_key_after_transport_authentication() {
    let ctx = zmq_ctx_new();
    let (pull, push, _, _) = sockets(ctx, false);
    set_bytes(push, SECRET, &[34; 32]);
    for socket in [pull, push] {
        helpers::set_int_opt(socket, DISCOVERY, 2); // Local mDNS, no public lookup.
        helpers::set_timeouts(socket, 10_000);
    }
    let remote = public_uri(push, "lifecycle");
    assert_eq!(
        omq_zmq::zmq_socket_monitor(pull, c"inproc://iroh-lifecycle".as_ptr(), 0x1228),
        0
    );
    let monitor = zmq_socket(ctx, 0);
    helpers::set_timeouts(monitor, 10_000);
    helpers::set_int_opt(monitor, ZMQ_LINGER, 0);
    assert_eq!(zmq_connect(monitor, c"inproc://iroh-lifecycle".as_ptr()), 0);
    assert_eq!(zmq_bind(pull, c"iroh://*/lifecycle".as_ptr()), 0);
    let local = helpers::last_endpoint(pull);
    assert_ne!(local.to_bytes(), remote.as_bytes());
    assert_eq!(zmq_connect(push, local.as_ptr()), 0);
    send_multipart(push, &[b"admitted"]);
    assert_eq!(recv_multipart(pull), vec![b"admitted".to_vec()]);
    for expected in [0x0008, 0x0020, 0x1000] {
        let event = recv_multipart(monitor);
        assert_eq!(
            u16::from_le_bytes(event[0][..2].try_into().unwrap()),
            expected
        );
        assert_eq!(
            event[1],
            if expected == 0x0008 {
                local.to_bytes()
            } else {
                remote.as_bytes()
            }
        );
    }
    assert_eq!(zmq_close(push), 0);
    let event = recv_multipart(monitor);
    assert_eq!(
        u16::from_le_bytes(event[0][..2].try_into().unwrap()),
        0x0200
    );
    assert_eq!(event[1], remote.as_bytes());
    for socket in [pull, monitor] {
        assert_eq!(zmq_close(socket), 0);
    }
    assert_eq!(zmq_ctx_term(ctx), 0);
}

#[test]
fn unavailable_iroh_service_reports_delay_and_retry_with_canonical_endpoint() {
    let ctx = zmq_ctx_new();
    let (pull, push, _, key) = sockets(ctx, false);
    helpers::set_int_opt(push, 18, 75); // ZMQ_RECONNECT_IVL
    assert_eq!(
        omq_zmq::zmq_socket_monitor(push, c"inproc://iroh-retry-monitor".as_ptr(), 0x0006),
        0
    );
    let monitor = zmq_socket(ctx, 0);
    helpers::set_timeouts(monitor, 3000);
    helpers::set_int_opt(monitor, ZMQ_LINGER, 0);
    assert_eq!(
        zmq_connect(monitor, c"inproc://iroh-retry-monitor".as_ptr()),
        0
    );
    let endpoint = std::ffi::CString::new(format!(
        "iroh://{}/absent",
        std::str::from_utf8(&key).unwrap()
    ))
    .unwrap();
    assert_eq!(zmq_connect(push, endpoint.as_ptr()), 0);
    for expected in [0x0002, 0x0004] {
        let event = recv_multipart(monitor);
        assert_eq!(event.len(), 2);
        assert_eq!(event[0].len(), 6);
        assert_eq!(
            u16::from_le_bytes(event[0][..2].try_into().unwrap()),
            expected
        );
        assert_eq!(event[1], endpoint.to_bytes());
        if expected == 0x0004 {
            let delay = i32::from_le_bytes(event[0][2..].try_into().unwrap());
            assert!(
                (68..=82).contains(&delay),
                "retry includes the configured jitter: {delay}"
            );
        }
    }
    for socket in [push, pull, monitor] {
        assert_eq!(zmq_close(socket), 0);
    }
    assert_eq!(zmq_ctx_term(ctx), 0);
}

#[test]
fn authentication_rejections_emit_auth_monitor_events_with_status() {
    for status in [None, Some(300), Some(400), Some(500)] {
        rejected_event(status);
    }
}

fn rejected_event(status: Option<u16>) {
    let ctx = zmq_ctx_new();
    let (pull, push, _, _) = sockets(ctx, true);
    let handler = status.map(|status| {
        start_zap_handler(ctx, ZMQ_REP, move |request| {
            vec![
                b"1.0".to_vec(),
                request[1].clone(),
                status.to_string().into_bytes(),
                b"denied".to_vec(),
                vec![],
                vec![],
            ]
        })
    });
    assert_eq!(
        omq_zmq::zmq_socket_monitor(pull, c"inproc://iroh-auth-monitor".as_ptr(), 0x6000),
        0
    );
    let monitor = zmq_socket(ctx, 0);
    helpers::set_timeouts(monitor, 3000);
    helpers::set_int_opt(monitor, ZMQ_LINGER, 0);
    assert_eq!(
        zmq_connect(monitor, c"inproc://iroh-auth-monitor".as_ptr()),
        0
    );
    assert_eq!(zmq_bind(pull, c"iroh://*/auth-event".as_ptr()), 0);
    let endpoint = helpers::last_endpoint(pull);
    assert_eq!(zmq_connect(push, endpoint.as_ptr()), 0);
    let event = recv_multipart(monitor);
    assert_eq!(event.len(), 2);
    assert_eq!(event[0].len(), 6);
    assert_eq!(
        u16::from_le_bytes(event[0][..2].try_into().unwrap()),
        0x4000
    );
    assert_eq!(
        i32::from_le_bytes(event[0][2..].try_into().unwrap()),
        i32::from(status.unwrap_or(400))
    );
    assert_eq!(event[1], endpoint.to_bytes());
    if let Some(handler) = handler {
        handler.join().unwrap();
    }
    for socket in [push, pull, monitor] {
        assert_eq!(zmq_close(socket), 0);
    }
    assert_eq!(zmq_ctx_term(ctx), 0);
}
