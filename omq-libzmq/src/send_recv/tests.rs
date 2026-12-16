use super::*;

const ZMQ_PUSH: c_int = 8;
const ZMQ_ENOTSUP: c_int = crate::error::ENOTSUP;

/// Set `int` options through the C API, asserting each succeeds.
fn set_int_options(socket: *mut libc::c_void, options: &[(c_int, i32)]) {
    for &(option, value) in options {
        assert_eq!(
            crate::zmq_setsockopt(socket, option, (&raw const value).cast(), size_of::<i32>()),
            0
        );
    }
}

/// Both `zmq_poll` and `ZMQ_EVENTS` must report the socket writable.
fn assert_pollout(socket: *mut libc::c_void) {
    let mut item = crate::poll::ZmqPollItem {
        socket,
        fd: 0,
        events: crate::poll::ZMQ_POLLOUT,
        revents: 0,
    };
    assert_eq!(crate::zmq_poll((&raw mut item).cast(), 1, 0), 1);
    assert_eq!(item.revents, crate::poll::ZMQ_POLLOUT);

    // 15 is ZMQ_EVENTS.
    let mut events = 0_i32;
    let mut size = size_of::<i32>();
    assert_eq!(
        crate::zmq_getsockopt(socket, 15, (&raw mut events).cast(), &raw mut size),
        0
    );
    assert_ne!(events & i32::from(crate::poll::ZMQ_POLLOUT), 0);
}

#[test]
fn lossy_pub_stays_writable_when_internal_lane_is_full() {
    let ctx = crate::zmq_ctx_new();
    let publisher = crate::zmq_socket(ctx, 1);
    // ZMQ_LINGER 0, ZMQ_SNDHWM 1.
    set_int_options(publisher, &[(17, 0), (23, 1)]);
    assert_eq!(crate::zmq_bind(publisher, c"tcp://127.0.0.1:0".as_ptr()), 0);

    // SAFETY: publisher is a live socket returned by zmq_socket.
    let socket = unsafe { crate::handle::socket(publisher) }.unwrap();
    let backend = socket.inner.get().unwrap();
    let io = socket.ctx.io_context().unwrap();

    let subscriber = io.blocking_socket(omq_tokio::SocketType::Sub, omq_tokio::Options::default());
    subscriber.subscribe("").unwrap();
    subscriber
        .connect(backend.last_bound_endpoint().unwrap())
        .unwrap();
    io.handle()
        .block_on(backend.wait_subscribed(1, Duration::from_secs(5)))
        .unwrap();

    // Park the IO runtime so the lane cannot drain while the sends fill it.
    let (paused_tx, paused_rx) = std::sync::mpsc::channel();
    let (resume_tx, resume_rx) = std::sync::mpsc::channel();
    let paused = io.handle().spawn(async move {
        paused_tx.send(()).unwrap();
        // A failed assertion drops resume_tx and releases the runtime.
        let _ = resume_rx.recv_timeout(Duration::from_secs(5));
    });
    paused_rx.recv_timeout(Duration::from_secs(5)).unwrap();

    for _ in 0..3 {
        assert_eq!(
            crate::zmq_send(publisher, b"body".as_ptr().cast(), 4, ZMQ_DONTWAIT),
            4
        );
    }

    assert!(matches!(
        try_send_message(socket, omq_tokio::Message::from("proxy")),
        Ok(SendMessageAttempt::Sent)
    ));
    assert_pollout(publisher);

    resume_tx.send(()).unwrap();
    io.handle().block_on(paused).unwrap();
    assert_eq!(
        subscriber.recv_timeout(Duration::from_secs(5)).unwrap(),
        omq_tokio::Message::from("body")
    );
    subscriber.close().unwrap();
    assert_eq!(crate::zmq_close(publisher), 0);
    assert_eq!(crate::zmq_ctx_term(ctx), 0);
}

#[test]
fn direct_inproc_req_rep_progresses_while_io_runtime_is_paused() {
    let ctx = crate::zmq_ctx_new();
    assert_eq!(crate::zmq_ctx_set(ctx, 1, 0), 0);
    let req = crate::zmq_socket(ctx, 3);
    let rep = crate::zmq_socket(ctx, 4);

    for socket in [req, rep] {
        for (option, value) in [(17, 0_i32), (27, 250), (28, 250)] {
            assert_eq!(
                crate::zmq_setsockopt(socket, option, (&raw const value).cast(), size_of::<i32>()),
                0
            );
        }
    }

    assert_eq!(
        crate::zmq_bind(rep, c"inproc://req-rep-with-paused-io".as_ptr()),
        0
    );
    assert_eq!(
        crate::zmq_connect(req, c"inproc://req-rep-with-paused-io".as_ptr()),
        0
    );
    let mut received = [0_u8; 4];

    // Finish both endpoints' READY transition before pausing setup/control.
    for (sender, receiver) in [(req, rep), (rep, req)] {
        assert_eq!(crate::zmq_send(sender, b"warm".as_ptr().cast(), 4, 0), 4);
        assert_eq!(
            crate::zmq_recv(receiver, received.as_mut_ptr().cast(), received.len(), 0),
            4
        );
    }

    // SAFETY: ctx is a live context returned by zmq_ctx_new.
    let context = unsafe { crate::handle::context(ctx) }.unwrap();
    let handle = context.handle().unwrap();

    let (paused_tx, paused_rx) = std::sync::mpsc::channel();
    let (resume_tx, resume_rx) = std::sync::mpsc::channel();
    let paused = handle.spawn(async move {
        paused_tx.send(()).unwrap();
        // Disconnect on a failed assertion also releases the runtime.
        let _ = resume_rx.recv_timeout(Duration::from_secs(3));
    });
    paused_rx.recv_timeout(Duration::from_secs(1)).unwrap();

    for (sender, receiver, body) in [(req, rep, b"ping"), (rep, req, b"pong")] {
        assert_eq!(
            crate::zmq_send(sender, body.as_ptr().cast(), body.len(), 0),
            4
        );
        assert_eq!(
            crate::zmq_recv(receiver, received.as_mut_ptr().cast(), received.len(), 0),
            4
        );
        assert_eq!(&received, body);
    }

    resume_tx.send(()).unwrap();
    handle.block_on(paused).unwrap();
    assert_eq!(crate::zmq_close(req), 0);
    assert_eq!(crate::zmq_close(rep), 0);
    assert_eq!(crate::zmq_ctx_term(ctx), 0);
}

#[test]
fn iovec_apis_are_link_compatible_stubs() {
    let ctx = crate::zmq_ctx_new();
    let push = crate::zmq_socket(ctx, ZMQ_PUSH);
    assert!(!push.is_null());

    let mut byte = b'x';
    let mut iov = ZmqIovec {
        iov_base: (&raw mut byte).cast(),
        iov_len: 1,
    };
    assert_eq!(zmq_sendiov(push, &raw mut iov, 1, 0), -1);
    assert_eq!(crate::zmq_errno(), ZMQ_ENOTSUP);

    let mut count = 1usize;
    assert_eq!(zmq_recviov(push, &raw mut iov, &raw mut count, 0), -1);
    assert_eq!(crate::zmq_errno(), ZMQ_ENOTSUP);

    crate::zmq_close(push);
    crate::zmq_ctx_term(ctx);
}

#[test]
fn ordinary_socket_keeps_direct_receive_without_metadata() {
    let context = crate::zmq_ctx_new();
    let socket = crate::zmq_socket(context, 7);
    assert_eq!(
        crate::zmq_bind(socket, c"inproc://ordinary-ring".as_ptr()),
        0
    );
    // SAFETY: this test owns the live socket on this thread.
    let sock = unsafe { crate::handle::socket(socket) }.unwrap();
    assert!(crate::send_recv::direct_frame_recv(sock));
    assert_eq!(crate::zmq_close(socket), 0);
    assert_eq!(crate::zmq_ctx_term(context), 0);
}

#[test]
fn metadata_activation_preserves_partial_multipart_and_existing_ring_peers() {
    let context = crate::zmq_ctx_new();
    let pull = crate::zmq_socket(context, 7);
    let old = crate::zmq_socket(context, 8);
    let new = crate::zmq_socket(context, 8);
    for socket in [pull, old, new] {
        set_int_options(socket, &[(27, 2000), (28, 2000), (17, 0)]);
    }
    let endpoint = c"inproc://metadata-transition";
    assert_eq!(crate::zmq_bind(pull, endpoint.as_ptr()), 0);
    assert_eq!(crate::zmq_connect(old, endpoint.as_ptr()), 0);
    assert_eq!(crate::zmq_send(old, b"head".as_ptr().cast(), 4, 2), 4);
    assert_eq!(crate::zmq_send(old, b"tail".as_ptr().cast(), 4, 0), 4);
    let mut buffer = [0_u8; 8];
    assert_eq!(crate::zmq_recv(pull, buffer.as_mut_ptr().cast(), 8, 0), 4);
    assert_eq!(&buffer[..4], b"head");
    // SAFETY: the socket remains owned by this test thread.
    let sock = unsafe { crate::handle::socket(pull) }.unwrap();
    enable_test_metadata(sock);
    let mut more = 0_i32;
    let mut length = size_of::<i32>();
    assert_eq!(
        crate::zmq_getsockopt(pull, 13, (&raw mut more).cast(), &raw mut length),
        0
    );
    assert_eq!(more, 1);
    assert_eq!(crate::zmq_recv(pull, buffer.as_mut_ptr().cast(), 8, 0), 4);
    assert_eq!(&buffer[..4], b"tail");
    assert_eq!(crate::zmq_connect(new, endpoint.as_ptr()), 0);
    assert_eq!(crate::zmq_send(old, b"old".as_ptr().cast(), 3, 0), 3);
    assert_eq!(crate::zmq_send(new, b"new".as_ptr().cast(), 3, 0), 3);
    let mut received = Vec::new();
    for _ in 0..2 {
        assert_eq!(crate::zmq_recv(pull, buffer.as_mut_ptr().cast(), 8, 0), 3);
        received.push(buffer[..3].to_vec());
    }
    received.sort();
    assert_eq!(received, [b"new".to_vec(), b"old".to_vec()]);
    for socket in [old, new, pull] {
        assert_eq!(crate::zmq_close(socket), 0);
    }
    assert_eq!(crate::zmq_ctx_term(context), 0);
}

#[test]
fn metadata_activation_keeps_actor_routed_backlog_in_order() {
    let context = crate::zmq_ctx_new();
    let router = crate::zmq_socket(context, 6);
    let dealer = crate::zmq_socket(context, 5);
    for socket in [router, dealer] {
        set_int_options(socket, &[(27, 2000), (28, 2000), (17, 0), (24, 1)]);
    }
    let endpoint = c"inproc://metadata-router-backlog";
    assert_eq!(crate::zmq_bind(router, endpoint.as_ptr()), 0);
    assert_eq!(crate::zmq_connect(dealer, endpoint.as_ptr()), 0);
    for sequence in 0_u8..64 {
        assert_eq!(
            crate::zmq_send(dealer, (&raw const sequence).cast(), 1, 0),
            1
        );
    }
    let mut buffer = [0_u8; 256];
    assert!(crate::zmq_recv(router, buffer.as_mut_ptr().cast(), 256, 0) > 0);
    // SAFETY: this test owns the socket throughout activation and receives.
    let sock = unsafe { crate::handle::socket(router) }.unwrap();
    enable_test_metadata(sock);
    for sequence in 0_u8..64 {
        if sequence > 0 {
            assert!(crate::zmq_recv(router, buffer.as_mut_ptr().cast(), 256, 0) > 0);
        }
        assert_eq!(
            crate::zmq_recv(router, buffer.as_mut_ptr().cast(), 256, 0),
            1
        );
        assert_eq!(buffer[0], sequence);
    }
    for socket in [dealer, router] {
        assert_eq!(crate::zmq_close(socket), 0);
    }
    assert_eq!(crate::zmq_ctx_term(context), 0);
}

fn enable_test_metadata(sock: &crate::socket::OmqSocket) {
    let config = sock.recv.sink_config.get().unwrap();
    if let Some(receiver) = config.enable_authenticated() {
        // SAFETY: this test owns bind/connect/receive on this application thread.
        *unsafe { sock.recv.authenticated.get() } = Some(receiver);
    }
}

#[test]
fn direct_inproc_delivery_keeps_peer_metadata() {
    let ctx = crate::zmq_ctx_new();
    let pull = crate::zmq_socket(ctx, 7);
    let push = crate::zmq_socket(ctx, 8);
    set_int_options(pull, &[(27, 2000)]);
    set_int_options(push, &[(28, 2000)]);
    let endpoint = c"inproc://direct-peer-metadata";
    assert_eq!(crate::zmq_bind(pull, endpoint.as_ptr()), 0);
    // SAFETY: this test owns the live PULL socket.
    enable_test_metadata(unsafe { crate::handle::socket(pull) }.unwrap());
    assert_eq!(
        crate::zmq_setsockopt(push, 5, b"alice".as_ptr().cast(), 5),
        0
    );
    assert_eq!(crate::zmq_connect(push, endpoint.as_ptr()), 0);
    assert_eq!(crate::zmq_send(push, b"x".as_ptr().cast(), 1, 0), 1);
    let mut storage = std::mem::MaybeUninit::uninit();
    assert_eq!(crate::zmq_msg_init(storage.as_mut_ptr()), 0);
    // SAFETY: zmq_msg_init just initialized the message.
    let mut msg = unsafe { storage.assume_init() };
    assert_eq!(crate::zmq_msg_recv(&raw mut msg, pull, 0), 1);
    for (key, expected) in [(c"Socket-Type", c"PUSH"), (c"Identity", c"alice")] {
        let property = crate::zmq_msg_gets(&raw const msg, key.as_ptr());
        assert!(!property.is_null(), "{key:?}");
        // SAFETY: the live message owns this non-null property.
        assert_eq!(unsafe { std::ffi::CStr::from_ptr(property) }, expected);
    }
    assert_eq!(crate::zmq_msg_close(&raw mut msg), 0);
    assert_eq!(crate::zmq_close(push), 0);
    assert_eq!(crate::zmq_close(pull), 0);
    assert_eq!(crate::zmq_ctx_term(ctx), 0);
}
