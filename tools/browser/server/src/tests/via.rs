use super::*;

fn via(faults: serde_json::Value) -> Via {
    let config: Config = serde_json::from_value(serde_json::json!({ "id": "v", "faults": faults }))
        .expect("a configuration of a via");
    Via {
        faults: Mutex::new(config.faults),
        seen: Mutex::default(),
    }
}

fn name(fault: Option<Fault>) -> String {
    format!("{fault:?}")
}

#[test]
fn a_fault_applies_to_its_endpoint_and_room_its_times_in_order() {
    let via = via(serde_json::json!([
        { "endpoint": "sync", "room": "a", "fault": "silent" },
        { "endpoint": "sync", "times": 2, "fault": { "delay": { "ms": 5 } } },
        { "endpoint": "events", "times": 1, "fault": "oversized" },
    ]));
    assert_eq!(name(via.fault("sync", Some("a"))), "Some(Silent)");
    assert_eq!(name(via.fault("sync", Some("a"))), "Some(Silent)");
    assert_eq!(name(via.fault("sync", Some("b"))), "Some(Delay { ms: 5 })");
    assert_eq!(name(via.fault("sync", None)), "Some(Delay { ms: 5 })");
    assert_eq!(name(via.fault("sync", Some("b"))), "None");
    assert_eq!(name(via.fault("heartbeat", Some("a"))), "None");
    assert_eq!(name(via.fault("events", Some("a"))), "Some(Oversized)");
    assert_eq!(name(via.fault("events", Some("a"))), "None");
}

#[test]
fn a_configuration_with_an_unknown_fault_or_field_is_refused() {
    for faults in [
        serde_json::json!([{ "endpoint": "sync", "fault": "lost" }]),
        serde_json::json!([{ "endpoint": "sync", "fault": "silent", "when": 1 }]),
        serde_json::json!([{ "endpoint": "sync", "fault": { "delay": { "ms": 1, "x": 2 } } }]),
    ] {
        let config = serde_json::json!({ "id": "v", "faults": faults });
        assert!(serde_json::from_value::<Config>(config).is_err());
    }
}

#[tokio::test]
async fn a_refusal_is_the_frame_of_its_error_with_its_status() {
    for (code, status) in [
        (ErrorCode::EventsDisabled, StatusCode::NOT_FOUND),
        (ErrorCode::Unauthorized, StatusCode::UNAUTHORIZED),
        (ErrorCode::Forbidden, StatusCode::FORBIDDEN),
        (ErrorCode::RateLimited, StatusCode::TOO_MANY_REQUESTS),
    ] {
        let response = refusal(Some("room-a"), code, None);
        assert_eq!(response.status(), status);
        assert!(!response.headers().contains_key(CACHE_CONTROL));
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("the body of a refusal");
        let refused: ServerMessage = zemdb_core::decode_message(&body).expect("a frame");
        let ServerMessage::Error {
            correlation_id: None,
            room_id: Some(room_id),
            code: of,
            ..
        } = refused
        else {
            panic!("the refusal is {refused:?}");
        };
        assert_eq!((room_id.as_str(), of), ("room-a", code));
    }
}

#[test]
fn a_refusal_with_an_age_says_that_a_browser_may_keep_it() {
    let response = refusal(Some("room-a"), ErrorCode::RoomNotFound, Some(600));
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
    let cache = response.headers().get(CACHE_CONTROL);
    assert_eq!(
        cache.and_then(|cache| cache.to_str().ok()),
        Some("max-age=600")
    );
}

#[test]
fn the_ends_of_an_event_of_a_block_are_its_blank_lines() {
    assert_eq!(ends(b"event: ops\ndata: x"), 0);
    assert_eq!(ends(b"\n"), 0);
    assert_eq!(ends(b"event: ops\ndata: x\n\n"), 1);
    assert_eq!(
        ends(b":\n\nevent: ops\ndata: x\n\nevent: ops\ndata: y\n\n"),
        3
    );
}
