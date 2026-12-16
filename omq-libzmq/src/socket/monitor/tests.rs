use super::*;
use omq_tokio::{
    AuthenticationStatus, Endpoint, IrohAddress, IrohOptions, MonitorEvent, PeerIdent,
};

fn endpoint(seed: u8) -> (Endpoint, PeerIdent) {
    let mut options = IrohOptions::default();
    options.set_secret_key(&[seed; 32]).unwrap();
    let key = options.public_key().unwrap();
    (
        Endpoint::Iroh(IrohAddress::new(Some(key), "service/one").unwrap()),
        PeerIdent::Iroh(key),
    )
}

#[test]
fn irohs_peer_events_name_the_remote_key_and_keep_the_service_suffix() {
    let (local, _) = endpoint(3);
    let (remote, peer_ident) = endpoint(4);
    let events = [
        MonitorEvent::Accepted {
            endpoint: local.clone(),
            peer_ident: peer_ident.clone(),
            connection_id: 1,
        },
        MonitorEvent::Connected {
            endpoint: remote.clone(),
            peer_ident: peer_ident.clone(),
            connection_id: 1,
        },
        MonitorEvent::HandshakeFailed {
            auth_status: None,
            endpoint: local.clone(),
            peer_ident: peer_ident.clone(),
            reason: "bad frame".into(),
        },
        MonitorEvent::AcceptFailed {
            endpoint: local.clone(),
            peer_ident: Some(peer_ident.clone()),
            failure: (&omq_tokio::Error::WouldBlock).into(),
        },
        MonitorEvent::HandshakeFailed {
            endpoint: local,
            peer_ident,
            auth_status: Some(AuthenticationStatus::Denied),
            reason: "denied".into(),
        },
    ];
    for event in events {
        let (_, _, address) = monitor_event_to_zmq(&event).unwrap();
        assert_eq!(address, remote.to_string());
    }
}

#[test]
fn accept_failure_preserves_operating_system_errno() {
    let (endpoint, peer_ident) = endpoint(6);
    let error = omq_tokio::Error::from(std::io::Error::from_raw_os_error(libc::EACCES));
    let event = MonitorEvent::AcceptFailed {
        endpoint: endpoint.clone(),
        peer_ident: Some(peer_ident),
        failure: (&error).into(),
    };
    assert_eq!(
        monitor_event_to_zmq(&event),
        Some((0x0040, libc::EACCES, endpoint.to_string()))
    );
}

#[test]
fn retry_values_saturate_at_the_c_protocol_limit() {
    let (endpoint, _) = endpoint(5);
    let events: Vec<_> = monitor_events_to_zmq(&MonitorEvent::ConnectDelayed {
        endpoint,
        retry_in: std::time::Duration::MAX,
        attempt: 1,
    })
    .collect();
    assert_eq!(events.len(), 2);
    assert_eq!((events[1].0, events[1].1), (0x0004, i32::MAX));
}
