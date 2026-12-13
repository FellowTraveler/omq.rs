use super::*;
use crate::{context::*, error::zmq_errno, opts::zmq_setsockopt, socket::*};
use std::ffi::{CString, c_void};

fn configure(socket: *mut c_void, seed: u8) -> CString {
    let secret = [seed; 32];
    assert_eq!(
        zmq_setsockopt(socket, ZMQ_IROH_SECRETKEY, secret.as_ptr().cast(), 32),
        0
    );
    let mut options = IrohOptions::default();
    options.set_secret_key(&secret).unwrap();
    let address =
        omq_tokio::IrohAddress::new(Some(options.public_key().unwrap()), "errors").unwrap();
    CString::new(format!("iroh://{address}")).unwrap()
}

fn integer(socket: *mut c_void, option: i32, value: i32) {
    assert_eq!(
        zmq_setsockopt(socket, option, (&raw const value).cast(), 4),
        0
    );
}

#[test]
fn malformed_uris_fail_all_four_c_endpoint_operations() {
    let ctx = zmq_ctx_new();
    let socket = zmq_socket(ctx, 0);
    let valid = configure(socket, 42);
    let key = &valid.to_str().unwrap()[7..47];
    let invalid = [
        "iroh://short/service".to_owned(),
        format!("iroh://{}/service", "~".repeat(40)),
        format!("iroh://{key}/*"),
        format!("iroh://{key}/{}", "x".repeat(249)),
    ];
    for uri in invalid {
        let uri = CString::new(uri).unwrap();
        for operation in [zmq_bind, zmq_connect, zmq_unbind, zmq_disconnect] {
            assert_eq!(operation(socket, uri.as_ptr()), -1);
            assert_eq!(zmq_errno(), libc::EINVAL, "{uri:?}");
        }
    }
    for operation in [zmq_connect, zmq_disconnect] {
        assert_eq!(operation(socket, c"iroh://*/errors".as_ptr()), -1);
        assert_eq!(zmq_errno(), libc::EINVAL);
    }
    assert_eq!(zmq_close(socket), 0);
    assert_eq!(zmq_ctx_term(ctx), 0);
}

#[test]
fn missing_key_and_custom_relay_fail_before_scheduling_connections() {
    let ctx = zmq_ctx_new();
    let socket = zmq_socket(ctx, 0);
    let temporary = zmq_socket(ctx, 0);
    let remote = configure(temporary, 43);
    for operation in [zmq_bind, zmq_connect] {
        assert_eq!(operation(socket, remote.as_ptr()), -1);
        assert_eq!(zmq_errno(), libc::EINVAL);
    }
    let local = configure(socket, 42);
    integer(socket, ZMQ_IROH_RELAY_MODE, 2);
    for operation in [zmq_bind, zmq_connect] {
        assert_eq!(operation(socket, local.as_ptr()), -1);
        assert_eq!(zmq_errno(), libc::EINVAL);
    }
    integer(socket, ZMQ_IROH_RELAY_MODE, 0);
    assert_eq!(zmq_bind(socket, remote.as_ptr()), -1);
    assert_eq!(zmq_errno(), libc::EADDRNOTAVAIL);
    for socket in [socket, temporary] {
        assert_eq!(zmq_close(socket), 0);
    }
    assert_eq!(zmq_ctx_term(ctx), 0);
}

#[test]
fn duplicate_service_and_different_live_tuple_report_address_in_use() {
    let ctx = zmq_ctx_new();
    assert_eq!(zmq_ctx_set(ctx, ZMQ_IROH_DISCOVERY, 0), 0);
    assert_eq!(zmq_ctx_set(ctx, ZMQ_IROH_RELAY_MODE, 0), 0);
    let first = zmq_socket(ctx, 0);
    let second = zmq_socket(ctx, 0);
    let address = configure(first, 42);
    configure(second, 42);
    assert_eq!(zmq_bind(first, address.as_ptr()), 0);
    assert_eq!(zmq_bind(second, address.as_ptr()), -1);
    assert_eq!(zmq_errno(), libc::EADDRINUSE);
    integer(second, ZMQ_IROH_DISCOVERY, 1);
    assert_eq!(zmq_bind(second, c"iroh://*/other".as_ptr()), -1);
    assert_eq!(zmq_errno(), libc::EADDRINUSE);
    assert_eq!(zmq_connect(second, address.as_ptr()), -1);
    assert_eq!(zmq_errno(), libc::EADDRINUSE);
    for socket in [second, first] {
        assert_eq!(zmq_close(socket), 0);
    }
    assert_eq!(zmq_ctx_term(ctx), 0);
}
