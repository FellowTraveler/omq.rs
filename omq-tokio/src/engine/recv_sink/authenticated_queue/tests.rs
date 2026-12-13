use super::*;
use crate::engine::{RecvSinkConfig, StateSignal};
use omq_proto::{Message, TrySendError};

fn configured(capacity: usize) -> (RecvSinkConfig, AuthenticatedRecvReceiver) {
    let (sink, receiver) = channel(capacity, Arc::new(|| {}));
    (
        RecvSinkConfig::new(
            sink,
            Arc::new(|| {}),
            Arc::new(StateSignal::new()),
            capacity,
        ),
        receiver,
    )
}

fn peer(config: &RecvSinkConfig, id: u64, user: &'static [u8]) -> RecvSink {
    let mut sink = config.take_sink_for_peer(id).unwrap();
    let mut properties = omq_proto::proto::PeerProperties::default();
    properties.add("User-Id", bytes::Bytes::from_static(user));
    sink.set_peer_properties(Arc::new(properties));
    sink
}

#[test]
fn peers_have_independent_capacity_and_receive_fairly_with_their_metadata() {
    let (config, mut receiver) = configured(2);
    let mut busy = peer(&config, 1, b"busy");
    let mut quiet = peer(&config, 2, b"quiet");
    for body in ["first", "second"] {
        busy.try_deliver(Message::single(body)).unwrap();
    }
    assert!(matches!(
        busy.try_deliver(Message::single("full")),
        Err(TrySendError::Full(_))
    ));
    quiet.try_deliver(Message::single("quiet")).unwrap();
    for (body, user) in [
        ("first", b"busy".as_slice()),
        ("quiet", b"quiet".as_slice()),
        ("second", b"busy".as_slice()),
    ] {
        let (message, properties) = receiver.try_recv().unwrap().into_parts();
        assert_eq!(message, Message::single(body));
        assert_eq!(
            properties.other,
            vec![("User-Id".into(), bytes::Bytes::copy_from_slice(user))]
        );
    }
    assert!(receiver.is_empty());
    drop(receiver);
    assert!(matches!(
        busy.try_deliver(Message::single("closed")),
        Err(TrySendError::Closed)
    ));
    let mut late = peer(&config, 3, b"late");
    assert!(matches!(
        late.try_deliver(Message::single("closed")),
        Err(TrySendError::Closed)
    ));
}

#[test]
fn churn_retires_empty_lanes_but_preserves_queued_messages_after_sender_drop() {
    let (config, mut receiver) = configured(1);
    let mut retained = peer(&config, 1, b"retained");
    retained.try_deliver(Message::single("retained")).unwrap();
    assert_eq!(config.departed_authenticated_lanes(), 0);
    drop(retained);
    assert_eq!(config.departed_authenticated_lanes(), 1);
    for id in 2..1002 {
        drop(peer(&config, id, b"empty"));
    }
    // Root registration, retained message, and the most recent departed lane.
    assert_eq!(receiver.lanes.lock().len(), 3);
    assert_eq!(
        receiver.try_recv().unwrap().into_parts().0,
        Message::single("retained")
    );
    assert_eq!(config.departed_authenticated_lanes(), 0);
    drop(config);
    assert!(matches!(
        receiver.try_recv(),
        Err(mpsc::error::TryRecvError::Disconnected)
    ));
    assert!(receiver.is_empty());
}

#[test]
fn a_ready_peer_after_many_idle_peers_never_reports_false_empty() {
    let (config, mut receiver) = configured(1);
    let idle: Vec<_> = (0..300).map(|id| peer(&config, id, b"idle")).collect();
    let mut active = peer(&config, 301, b"active");
    active.try_deliver(Message::single("ready")).unwrap();
    assert!(!receiver.is_empty());
    assert_eq!(
        receiver.try_recv().unwrap().into_parts().0,
        Message::single("ready")
    );
    assert!(receiver.is_empty());
    drop(idle);
}
