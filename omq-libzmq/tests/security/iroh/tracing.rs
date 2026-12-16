use super::*;

const TRACING: i32 = 1109;
const CHILD_CASE: &str = "OMQ_IROH_TRACING_TEST_CASE";

#[test]
fn tracing_configuration_is_process_wide_and_idempotent() {
    if let Ok(case) = std::env::var(CHILD_CASE) {
        check_tracing(&case);
        return;
    }
    for case in ["off", "trace", "host"] {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "iroh::tracing::tracing_configuration_is_process_wide_and_idempotent",
                "--nocapture",
            ])
            .env(CHILD_CASE, case)
            .env("IROH_C_LOG", if case == "trace" { "trace" } else { "off" })
            .output()
            .unwrap();
        assert!(output.status.success(), "{case}: {output:?}");
        assert!(
            String::from_utf8_lossy(&output.stdout).contains("1 passed;"),
            "{case}: child test did not run"
        );
    }
}

fn check_tracing(case: &str) {
    use ::tracing::dispatcher::{Dispatch, get_default, set_global_default};
    use tracing_subscriber::Registry;

    if case == "host" {
        set_global_default(Dispatch::new(Registry::default())).unwrap();
    }
    let first = zmq_ctx_new();
    let second = zmq_ctx_new();
    assert_eq!(omq_zmq::zmq_ctx_get(first, TRACING), 0);
    for context in [first, second, first] {
        assert_eq!(zmq_ctx_set(context, TRACING, 1), 0);
        assert_eq!(omq_zmq::zmq_ctx_get(first, TRACING), 1);
        assert_eq!(omq_zmq::zmq_ctx_get(second, TRACING), 1);
    }
    if case == "host" {
        assert!(get_default(Dispatch::is::<Registry>));
    } else {
        assert!(!get_default(
            Dispatch::is::<::tracing::subscriber::NoSubscriber>
        ));
        assert_eq!(
            ::tracing::enabled!(::tracing::Level::TRACE),
            case == "trace"
        );
        assert_eq!(
            ::tracing::enabled!(::tracing::Level::ERROR),
            case == "trace"
        );
    }
    let socket = zmq_socket(first, ZMQ_PULL);
    let value = 1_i32;
    assert_eq!(
        zmq_setsockopt(socket, TRACING, (&raw const value).cast(), size_of::<i32>()),
        -1
    );
    assert_eq!(omq_zmq::zmq_errno(), libc::EINVAL);
    assert_eq!(zmq_close(socket), 0);
    assert_eq!(zmq_ctx_term(first), 0);
    assert_eq!(zmq_ctx_term(second), 0);
}
