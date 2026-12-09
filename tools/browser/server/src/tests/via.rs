use super::*;

fn via(faults: serde_json::Value) -> Via {
    marked(faults, serde_json::json!([]))
}

fn marked(faults: serde_json::Value, marks: serde_json::Value) -> Via {
    let config = serde_json::json!({ "id": "v", "faults": faults, "marks": marks });
    let config: Config = serde_json::from_value(config).expect("a configuration of a via");
    Via {
        faults: Mutex::new(config.faults),
        marks: config.marks,
        uploads: Mutex::default(),
        seen: Mutex::default(),
    }
}

/// The frame of the chunk `index` of `total` of the snapshot `hash`, with `data`.
fn chunk(hash: u8, index: u32, total: u32, data: &[u8]) -> Vec<u8> {
    encode_message(&ClientMessage::UploadSnapshotChunk {
        correlation_id: zemdb_core::CorrelationId::new(1),
        room_id: RoomId::new("room-a").expect("a room id"),
        snapshot_head_seq: zemdb_core::SequenceNumber::new(9),
        chunk_index: index,
        total_chunks: total,
        total_bytes: 0,
        snapshot_hash: [hash; 32],
        data: Bytes::copy_from_slice(data),
        room_incarnation: 1,
    })
    .expect("the frame of a chunk")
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

#[test]
fn a_body_records_the_marks_of_its_via_that_it_holds() {
    let via = marked(serde_json::json!([]), serde_json::json!(["ONE", "TWO", ""]));
    assert_eq!(via.marks_in(b"..ONE.."), ["ONE"]);
    assert_eq!(via.marks_in(b"TWO and ONE"), ["ONE", "TWO"]);
    assert!(via.marks_in(b"neither O-N-E nor TW0").is_empty());
    assert!(via.marks_in(b"").is_empty());
    assert!(
        serde_json::from_value::<Config>(serde_json::json!({ "id": "v", "marks": "ONE" })).is_err()
    );
}

#[test]
fn a_snapshot_uploaded_in_chunks_is_decoded_once_they_are_all_there() {
    let via = marked(
        serde_json::json!([]),
        serde_json::json!(["SEALED", "CLEAR"]),
    );
    // Letters of a small alphabet, in an order of their own, with the mark among them: Zstd codes
    // the literals of the block with Huffman, so the mark is not in the bytes of the snapshot as
    // it comes, only once it is decoded.
    let mut state: u32 = 0x2026_1201;
    let mut letter = || {
        state = state.wrapping_mul(1_103_515_245).wrapping_add(12_345);
        b'a' + u8::try_from((state >> 16) % 16).expect("a letter")
    };
    let letters: Vec<u8> = (0..4096).map(|_| letter()).collect();
    let payload = [&letters[..2048], b"CLEAR", &letters[2048..]].concat();
    let snapshot = zemdb_storage::snapshot::encode_snapshot_envelope(&payload, true, 3)
        .expect("a snapshot compressed with zstd");
    assert!(
        !holds(&snapshot, b"CLEAR"),
        "the compressed snapshot shows the mark"
    );
    assert!(holds(&payload, b"CLEAR"));
    let thirds: Vec<&[u8]> = snapshot.chunks(snapshot.len().div_ceil(3)).collect();
    assert_eq!(thirds.len(), 3);
    // In any order, and next to the chunks of another snapshot.
    assert_eq!(via.uploaded(&chunk(1, 2, 3, thirds[2])), None);
    assert_eq!(via.uploaded(&chunk(2, 0, 2, b"other")), None);
    assert_eq!(via.uploaded(&chunk(1, 0, 3, thirds[0])), None);
    let complete = via.uploaded(&chunk(1, 1, 3, thirds[1]));
    assert_eq!(complete, Some(Ok(vec!["CLEAR".to_string()])));
    // Once complete, the snapshot is forgotten: its chunks again make another.
    assert_eq!(via.uploaded(&chunk(1, 0, 3, thirds[0])), None);
    // One that does not decode says why.
    let broken = via.uploaded(&chunk(2, 1, 2, b"snapshot"));
    assert!(matches!(broken, Some(Err(_))), "{broken:?}");
    // A body that is not the frame of a chunk counts for no snapshot.
    assert_eq!(via.uploaded(b"not a frame"), None);
}

#[test]
fn a_commit_records_its_mutation_id_and_another_body_none() {
    let commit = encode_message(&ClientMessage::Commit {
        correlation_id: zemdb_core::CorrelationId::new(1),
        room_id: RoomId::new("room-a").expect("a room id"),
        client_id: zemdb_core::ClientId::new("client-a").expect("a client id"),
        mutation_id: zemdb_core::MutationId::new([0xab; 16]),
        last_ack_seq: zemdb_core::SequenceNumber::new(0),
        op: zemdb_core::Operation::delete(0, zemdb_core::PrimaryKey::single(1i64), 0),
    })
    .expect("the frame of a commit");
    let id = "ab".repeat(16);
    assert_eq!(mutation_of(&commit).as_deref(), Some(id.as_str()));
    assert_eq!(mutation_of(&chunk(1, 0, 1, b"data")), None);
    assert_eq!(mutation_of(b"not a frame"), None);
}
