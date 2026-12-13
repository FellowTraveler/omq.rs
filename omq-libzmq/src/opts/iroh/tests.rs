use super::*;

mod endpoint_errors;

fn value(bytes: &[u8]) -> OptIn {
    OptIn::new(bytes.as_ptr().cast(), bytes.len())
}

#[test]
fn strict_integer_and_string_validation_is_transactional() {
    let mut opts = IrohOptions::default();
    assert!(set_value(&mut opts, ZMQ_IROH_DISCOVERY, value(&8_i32.to_ne_bytes())).is_err());
    assert_eq!(opts.discovery, 7);
    for invalid in [-1_i32, 2] {
        assert!(set_value(&mut opts, ZMQ_IROH_HANDOVER, value(&invalid.to_ne_bytes())).is_err());
    }
    assert!(set_value(&mut opts, ZMQ_IROH_DISCOVERY, value(&[0; 8])).is_err());
    set_value(
        &mut opts,
        ZMQ_IROH_RELAY_URL,
        value(b"https://relay.example/\0"),
    )
    .unwrap();
    assert_eq!(opts.relay_url(), "https://relay.example");
    assert!(
        set_value(
            &mut opts,
            ZMQ_IROH_RELAY_URL,
            value(b"https://bad\0.example")
        )
        .is_err()
    );
    assert_eq!(opts.relay_url(), "https://relay.example");
    assert!(set_value(&mut opts, ZMQ_IROH_CONNECT_ADDR, value(b"localhost:1234")).is_err());
    set_value(&mut opts, ZMQ_IROH_CONNECT_ADDR, value(b"[::1]:3456\0")).unwrap();
    assert_eq!(opts.connect_addr, Some("[::1]:3456".parse().unwrap()));
}

#[test]
fn public_key_buffer_contract_is_exact() {
    let mut opts = IrohOptions::default();
    opts.set_secret_key(&[9; 32]).unwrap();
    for capacity in 0..=45 {
        let mut buffer = [0_u8; 45];
        let mut len = capacity;
        let result = get_value(
            &opts,
            ZMQ_IROH_PUBLICKEY,
            OptOut::new(buffer.as_mut_ptr().cast(), &raw mut len),
        );
        assert_eq!(
            result.is_ok(),
            capacity == 32 || capacity >= 41,
            "{capacity}"
        );
        if capacity == 32 {
            assert_eq!(&buffer[..32], &opts.public_key().unwrap());
        }
        if capacity >= 41 {
            assert_eq!(len, 41);
            assert_eq!(buffer[40], 0);
        }
    }
    assert!(set_value(&mut opts, ZMQ_IROH_PUBLICKEY, value(&[1; 32])).is_err());
}

#[test]
fn context_defaults_are_copied_only_at_socket_creation() {
    let ctx = crate::context::zmq_ctx_new();
    let first = crate::socket::zmq_socket(ctx, 0);
    assert_eq!(crate::context::zmq_ctx_set(ctx, ZMQ_IROH_DISCOVERY, 0), 0);
    let url = b"https://relay.example///\0";
    assert_eq!(
        crate::context::zmq_ctx_set_ext(ctx, ZMQ_IROH_RELAY_URL, url.as_ptr().cast(), url.len()),
        0
    );
    let second = crate::socket::zmq_socket(ctx, 0);
    for (sock, expected) in [(first, 7_i32), (second, 0_i32)] {
        let mut actual = -1_i32;
        let mut len = 4;
        assert_eq!(
            crate::opts::zmq_getsockopt(
                sock,
                ZMQ_IROH_DISCOVERY,
                (&raw mut actual).cast(),
                &raw mut len
            ),
            0
        );
        assert_eq!(actual, expected);
    }
    assert_eq!(crate::context::zmq_ctx_get(ctx, ZMQ_IROH_DISCOVERY), 0);
    assert_eq!(crate::context::zmq_ctx_set(ctx, ZMQ_IROH_SECRETKEY, 1), -1);
    assert_eq!(crate::context::zmq_ctx_set(ctx, ZMQ_IROH_TRACING, 2), -1);
    for sock in [first, second] {
        assert_eq!(crate::socket::zmq_close(sock), 0);
    }
    assert_eq!(crate::context::zmq_ctx_term(ctx), 0);
}

#[test]
fn c_binds_capture_options_after_backend_materialization() {
    let ctx = crate::context::zmq_ctx_new();
    assert_eq!(crate::context::zmq_ctx_set(ctx, ZMQ_IROH_DISCOVERY, 0), 0);
    assert_eq!(crate::context::zmq_ctx_set(ctx, ZMQ_IROH_RELAY_MODE, 0), 0);
    let socket = crate::socket::zmq_socket(ctx, 0);
    for seed in [21_u8, 22] {
        let key = [seed; 32];
        assert_eq!(
            crate::opts::zmq_setsockopt(socket, ZMQ_IROH_SECRETKEY, key.as_ptr().cast(), key.len()),
            0
        );
        assert_eq!(
            crate::socket::zmq_bind(socket, c"iroh://*/snapshot".as_ptr()),
            0
        );
    }
    assert_eq!(
        crate::socket::zmq_unbind(socket, c"iroh://*/snapshot".as_ptr()),
        0
    );
    assert_eq!(crate::socket::zmq_close(socket), 0);
    assert_eq!(crate::context::zmq_ctx_term(ctx), 0);
}

#[test]
fn missing_endpoint_operations_return_enoent_and_wildcard_disconnect_is_invalid() {
    let ctx = crate::context::zmq_ctx_new();
    let socket = crate::socket::zmq_socket(ctx, 0);
    let seed = [42_u8; 32];
    assert_eq!(
        crate::opts::zmq_setsockopt(socket, ZMQ_IROH_SECRETKEY, seed.as_ptr().cast(), seed.len()),
        0
    );
    let mut options = IrohOptions::default();
    options.set_secret_key(&seed).unwrap();
    let endpoint =
        omq_tokio::IrohAddress::new(Some(options.public_key().unwrap()), "missing").unwrap();
    let address = std::ffi::CString::new(format!("iroh://{endpoint}")).unwrap();
    for operation in [crate::socket::zmq_unbind, crate::socket::zmq_disconnect] {
        assert_eq!(operation(socket, address.as_ptr()), -1);
        assert_eq!(crate::error::zmq_errno(), libc::ENOENT);
    }
    assert_eq!(
        crate::socket::zmq_bind(socket, c"inproc://materialized".as_ptr()),
        0
    );
    for operation in [crate::socket::zmq_unbind, crate::socket::zmq_disconnect] {
        assert_eq!(operation(socket, address.as_ptr()), -1);
        assert_eq!(crate::error::zmq_errno(), libc::ENOENT);
    }
    assert_eq!(
        crate::socket::zmq_disconnect(socket, c"iroh://*/missing".as_ptr()),
        -1
    );
    assert_eq!(crate::error::zmq_errno(), libc::EINVAL);
    assert_eq!(crate::socket::zmq_close(socket), 0);
    assert_eq!(crate::context::zmq_ctx_term(ctx), 0);
}
