use super::{json_row, unused, values, Asked};
use serde_json::{json, Map, Value as Json};
use zemdb_client::Row;
use zemdb_core::Value;

fn object(json: Json) -> Map<String, Json> {
    match json {
        Json::Object(map) => map,
        other => panic!("{other} is not an object"),
    }
}

#[test]
fn the_values_of_a_row_in_json_are_the_values_of_the_client() {
    let row = object(json!({
        "nothing": null,
        "yes": true,
        "count": -7,
        "name": "Ana",
        "id": { "uuid": "A1B2C3D4-0000-4000-8000-00000000000F" },
        "bare": { "uuid": "a1b2c3d400004000800000000000000f" },
    }));
    let mut got = values(row).unwrap();
    got.sort_by(|(a, _), (b, _)| a.cmp(b));
    let uuid = [
        0xa1, 0xb2, 0xc3, 0xd4, 0, 0, 0x40, 0, 0x80, 0, 0, 0, 0, 0, 0, 0x0f,
    ];
    let expected = vec![
        ("bare".to_string(), Value::Uuid(uuid)),
        ("count".to_string(), Value::Int(-7)),
        ("id".to_string(), Value::Uuid(uuid)),
        ("name".to_string(), Value::from("Ana")),
        ("nothing".to_string(), Value::Null),
        ("yes".to_string(), Value::Bool(true)),
    ];
    assert_eq!(got, expected);
}

#[test]
fn what_is_not_a_value_of_a_row_in_json_is_refused() {
    for refused in [
        json!({ "x": 1.5 }),
        json!({ "x": [1] }),
        json!({ "x": { "uuid": "a1b2c3d4" } }),
        json!({ "x": { "uuid": "a1b2c3d4-00004000-8000-00000000000f-" } }),
        json!({ "x": { "uuid": "a1b2c3d40-000-4000-8000-00000000000f" } }),
        json!({ "x": { "uuid": "g1b2c3d400004000800000000000000f" } }),
        json!({ "x": { "uuid": "a1b2c3d400004000800000000000000f", "more": 1 } }),
        json!({ "x": { "other": "a1b2c3d400004000800000000000000f" } }),
    ] {
        let said = values(object(refused.clone()));
        assert!(said.is_err(), "{refused} gave {said:?}");
    }
}

#[test]
fn a_row_reads_in_json_with_its_uuid_in_lowercase_with_hyphens() {
    let mut uuid = [0u8; 16];
    uuid[0] = 0xab;
    uuid[15] = 0x01;
    let row: Row = [
        ("id".to_string(), Value::Uuid(uuid)),
        ("name".to_string(), Value::from("Bob")),
        ("count".to_string(), Value::Int(3)),
        ("yes".to_string(), Value::Bool(false)),
        ("nothing".to_string(), Value::Null),
    ]
    .into_iter()
    .collect();
    let read = json_row(&row).unwrap();
    let expected = json!({
        "id": "ab000000-0000-0000-0000-000000000001",
        "name": "Bob",
        "count": 3,
        "yes": false,
        "nothing": null,
    });
    assert_eq!(Json::Object(read), expected);
    let float: Row = [("x".to_string(), Value::Float(1.5))].into_iter().collect();
    assert!(json_row(&float).is_err());
}

#[test]
fn a_route_takes_only_its_fields() {
    let asked = |json: Json| serde_json::from_value::<Asked>(json).unwrap();
    let open = asked(json!({ "name": "a", "room_id": "r", "person": "p" }));
    assert_eq!(unused("open", &open), None);
    assert_eq!(unused("insert", &open), Some("room_id"));
    let insert = asked(json!({ "name": "a", "table": "t", "row": {} }));
    assert_eq!(unused("insert", &insert), None);
    assert_eq!(unused("delete", &insert), Some("row"));
    assert_eq!(unused("rows", &insert), Some("table"));
    let scan = asked(json!({ "name": "a", "table": "t", "head": 3 }));
    assert_eq!(unused("scan", &scan), None);
    assert_eq!(unused("write", &scan), Some("head"));
    let close = asked(json!({ "name": "a" }));
    assert_eq!(unused("close", &close), None);
}
