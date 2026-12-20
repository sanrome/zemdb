use super::*;
use zemdb_core::{OwnerIdentity, Schema};

/// A table with a column of each type, and a table keyed by a float.
fn schema() -> Schema {
    let kinds = TableSchema::builder("kinds")
        .primary_key("id", DataType::Int)
        .nullable_column("int", DataType::Int)
        .nullable_column("float", DataType::Float)
        .nullable_column("time", DataType::Timestamp)
        .nullable_column("uuid", DataType::Uuid)
        .nullable_column("string", DataType::String)
        .nullable_column("bytes", DataType::Bytes)
        .nullable_column("bool", DataType::Bool);
    let floats = TableSchema::builder("floats")
        .primary_key("x", DataType::Float)
        .primary_key("owner", DataType::String)
        .nullable_column("y", DataType::Float)
        .owner("owner", OwnerIdentity::ClientId);
    Schema::builder().table(kinds).table(floats).build()
}

const UUID: &str = "0123abcd-89ab-cdef-0123-456789abcdef";
const UUID_BYTES: [u8; 16] = [
    0x01, 0x23, 0xab, 0xcd, 0x89, 0xab, 0xcd, 0xef, 0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef,
];

/// Every column of `table`, as a call that names them copies them.
fn all(table: &TableSchema) -> Columns {
    Columns::of(table, table.columns().iter().map(|column| column.name()))
}

/// The value of `value` in the column `column` of `table`, resolved as a row.
fn resolved(table: &str, column: &str, value: PageValue) -> Result<Value, ClientError> {
    let schema = schema();
    let table = schema.get_table_by_name(table).unwrap();
    let mut resolved = row(&all(table), PageRow::new().with(column, value))?;
    Ok(resolved.remove(column).unwrap())
}

/// Whether `resolved` is the `InvalidOperation` of the column `column` of `table`, without
/// `value` in its message.
fn refused(resolved: Result<Value, ClientError>, table: &str, column: &str, value: &str) -> bool {
    let Err(ClientError::InvalidOperation(message)) = resolved else {
        return false;
    };
    let names = message.contains(&format!("'{table}'")) && message.contains(&format!("'{column}'"));
    names && (value.is_empty() || !message.contains(value))
}

#[test]
fn each_type_of_column_takes_its_values_of_the_page_and_refuses_the_others() {
    let values = [
        ("null", PageValue::Null),
        ("boolean", PageValue::Bool(true)),
        ("number", PageValue::Number(7.0)),
        ("bigint", PageValue::BigInt(7)),
        ("string", PageValue::String(UUID.to_string())),
        ("Uint8Array", PageValue::Bytes(vec![1, 2])),
        ("Date", PageValue::Date(7.0)),
    ];
    let taken = |column: &str, kind: &str| -> Option<Value> {
        match (column, kind) {
            (_, "null") => Some(Value::Null),
            ("int", "number" | "bigint") => Some(Value::Int(7)),
            ("float", "number") => Some(Value::Float(7.0)),
            ("time", "Date") => Some(Value::Timestamp(7)),
            ("uuid", "string") => Some(Value::Uuid(UUID_BYTES)),
            ("string", "string") => Some(Value::from(UUID)),
            ("bytes", "Uint8Array") => Some(Value::Bytes(vec![1, 2].into())),
            ("bool", "boolean") => Some(Value::Bool(true)),
            _ => None,
        }
    };
    let columns = ["int", "float", "time", "uuid", "string", "bytes", "bool"];
    for column in columns {
        for (kind, value) in values.clone() {
            let resolved = resolved("kinds", column, value);
            match taken(column, kind) {
                Some(expected) => assert_eq!(resolved, Ok(expected), "{column} {kind}"),
                None => assert!(
                    refused(resolved.clone(), "kinds", column, UUID),
                    "{column} {kind}: {resolved:?}"
                ),
            }
        }
    }
}

#[test]
fn an_int_takes_a_safe_integer_or_a_bigint_and_nothing_rounded() {
    let max = 9_007_199_254_740_991.0;
    for (number, int) in [(max, 9_007_199_254_740_991), (-max, -9_007_199_254_740_991)] {
        assert_eq!(
            resolved("kinds", "int", PageValue::Number(number)),
            Ok(Value::Int(int))
        );
    }
    // `-0` is the integer `0`.
    assert_eq!(
        resolved("kinds", "int", PageValue::Number(-0.0)),
        Ok(Value::Int(0))
    );
    for number in [
        max + 1.0,
        -max - 1.0,
        1.5,
        -0.5,
        f64::NAN,
        f64::INFINITY,
        1e300,
    ] {
        let resolved = resolved("kinds", "int", PageValue::Number(number));
        assert!(
            refused(resolved.clone(), "kinds", "int", &number.to_string()),
            "{number}: {resolved:?}"
        );
    }
    for int in [i64::MIN, i64::MAX] {
        assert_eq!(
            resolved("kinds", "int", PageValue::BigInt(int)),
            Ok(Value::Int(int))
        );
    }
}

#[test]
fn a_float_is_built_as_rust_builds_it_and_refuses_nan_only_in_a_column_of_the_key() {
    let Ok(Value::Float(zero)) = resolved("kinds", "float", PageValue::Number(-0.0)) else {
        panic!("not a float");
    };
    assert_eq!(zero.to_bits(), 0.0_f64.to_bits(), "-0 is 0");
    let nan = f64::from_bits(0x7ff8_0000_0000_0001);
    let Ok(Value::Float(read)) = resolved("floats", "y", PageValue::Number(nan)) else {
        panic!("a NaN out of the key is a value");
    };
    assert!(read.is_nan());
    for nan in [f64::NAN, -f64::NAN, nan] {
        let resolved = resolved("floats", "x", PageValue::Number(nan));
        assert!(refused(resolved.clone(), "floats", "x", ""), "{resolved:?}");
    }
    // Also in a key, and in a bound of a scan.
    let schema = schema();
    let floats = schema.get_table_by_name("floats").unwrap();
    let nan_key = || PageKey::new().with("x", PageValue::Number(f64::NAN));
    assert!(matches!(
        key(&all(floats), nan_key()),
        Err(ClientError::InvalidOperation(_))
    ));
    let scan_of = |bound| PageScan {
        start: bound,
        ..Scan::new().into()
    };
    let scanned = scan(&all(floats), scan_of(Bound::Excluded(nan_key())));
    assert!(matches!(scanned, Err(ClientError::InvalidOperation(_))));
    let number = nan_key().with("x", PageValue::Number(2.5));
    let scanned = scan(&all(floats), scan_of(Bound::Included(number)));
    assert!(scanned.is_ok(), "{scanned:?}");
}

#[test]
fn a_timestamp_takes_a_valid_date_only() {
    for time in [0.0, -8.64e15, 8.64e15, -1.0] {
        let resolved = resolved("kinds", "time", PageValue::Date(time));
        assert_eq!(resolved, Ok(Value::Timestamp(time as i64)));
    }
    let next = 8.64e15 + 1.0;
    for time in [f64::NAN, next, -next, 0.5, f64::INFINITY, f64::NEG_INFINITY] {
        let resolved = resolved("kinds", "time", PageValue::Date(time));
        assert!(
            refused(resolved.clone(), "kinds", "time", &time.to_string()),
            "{time}: {resolved:?}"
        );
    }
}

#[test]
fn a_uuid_takes_its_digits_in_any_case_with_or_without_hyphens_and_nothing_around_them() {
    let digits = UUID.replace('-', "");
    for uuid in [
        UUID.to_string(),
        UUID.to_uppercase(),
        digits.clone(),
        digits.to_uppercase(),
    ] {
        let resolved = resolved("kinds", "uuid", PageValue::String(uuid.clone()));
        assert_eq!(resolved, Ok(Value::Uuid(UUID_BYTES)), "{uuid}");
    }
    let around = [
        format!("{{{UUID}}}"),
        format!("urn:uuid:{UUID}"),
        format!(" {UUID}"),
    ];
    for uuid in around
        .into_iter()
        .chain([String::new(), UUID.replace('-', "_")])
    {
        let resolved = resolved("kinds", "uuid", PageValue::String(uuid.clone()));
        assert!(
            refused(resolved.clone(), "kinds", "uuid", UUID),
            "{uuid}: {resolved:?}"
        );
    }
}

#[test]
fn a_column_that_the_table_lacks_is_refused_unless_its_value_is_typed() {
    let resolved_unknown = resolved("kinds", "mood", PageValue::String("glad".to_string()));
    assert!(
        refused(resolved_unknown.clone(), "kinds", "mood", "glad"),
        "{resolved_unknown:?}"
    );
    // The facade checks a typed value, as it checks one of Rust.
    let typed = resolved("kinds", "mood", PageValue::Typed(Value::from(f64::NAN)));
    assert!(
        matches!(typed, Ok(Value::Float(nan)) if nan.is_nan()),
        "{typed:?}"
    );
    let typed = resolved("floats", "x", PageValue::Typed(Value::Int(1)));
    assert_eq!(typed, Ok(Value::Int(1)));
}

#[test]
fn a_watch_resolves_its_key_or_its_scan() {
    let schema = schema();
    let kinds = schema.get_table_by_name("kinds").unwrap();
    let page = PageKey::new().with("id", PageValue::Number(3.0));
    let Ok(Read::Row(read)) = watch(&all(kinds), super::super::Watch::Row(page.clone())) else {
        panic!("not a row");
    };
    assert_eq!(read, Key::new().with("id", 3));
    let scan_of = PageScan {
        end: Bound::Included(page),
        limit: Some(2),
        columns: Some(vec!["int".to_string()]),
        ..Scan::new().into()
    };
    let Ok(Read::Rows(read)) = watch(&all(kinds), super::super::Watch::Rows(scan_of)) else {
        panic!("not rows");
    };
    let expected = Scan {
        end: Bound::Included(Key::new().with("id", 3)),
        limit: Some(2),
        columns: Some(vec!["int".to_string()]),
        ..Scan::new()
    };
    assert_eq!(read, expected);
    let wrong = PageKey::new().with("id", PageValue::Number(0.5));
    let read = watch(&all(kinds), super::super::Watch::Row(wrong));
    assert!(
        matches!(read, Err(ClientError::InvalidOperation(_))),
        "{read:?}"
    );
}

#[test]
fn a_value_of_the_page_is_equal_to_another_by_its_bits() {
    let nan = |bits| PageValue::Number(f64::from_bits(bits));
    assert_eq!(nan(0x7ff8_0000_0000_0001), nan(0x7ff8_0000_0000_0001));
    assert_ne!(nan(0x7ff8_0000_0000_0001), nan(0x7ff8_0000_0000_0002));
    assert_ne!(PageValue::Number(0.0), PageValue::Number(-0.0));
    assert_ne!(PageValue::Date(1.0), PageValue::Number(1.0));
    assert_ne!(PageValue::BigInt(1), PageValue::Typed(Value::Int(1)));
    assert_eq!(PageValue::from(1), PageValue::Typed(Value::Int(1)));
}

#[test]
fn a_call_copies_of_the_schema_only_the_columns_that_it_names_and_the_table_has() {
    let schema = schema();
    let kinds = schema.get_table_by_name("kinds").unwrap();
    let columns = Columns::of(kinds, ["int", "nope", "id"]);
    assert_eq!(columns.table, "kinds");
    let named = Vec::from_iter(
        columns
            .columns
            .iter()
            .map(|(name, column)| (name.as_str(), column.data_type, column.in_key)),
    );
    assert_eq!(
        named,
        [("id", DataType::Int, true), ("int", DataType::Int, false)]
    );
}

#[test]
fn a_uuid_of_the_length_of_one_whose_bytes_are_not_ascii_is_refused_without_a_panic() {
    // `Value::parse_uuid` looks at the bytes: a string of 36 or 32 bytes of UTF-8 that are not
    // ASCII digits, also with a hyphen where one goes, is no UUID, and nothing panics.
    let wide = "é".repeat(16); // 32 bytes
    let hyphened = format!(
        "{}-{}-{}-{}-{}",
        "é".repeat(4),
        "éé",
        "éé",
        "éé",
        "é".repeat(6)
    );
    assert_eq!(hyphened.len(), 36);
    let mixed = "0123abcd-89ab-cdef-0123-456789abcdé".to_string(); // 36 bytes, 35 characters
    assert_eq!(mixed.len(), 36);
    for uuid in [wide, hyphened, mixed, "０".repeat(32)] {
        let resolved = resolved("kinds", "uuid", PageValue::String(uuid.clone()));
        assert!(
            refused(resolved.clone(), "kinds", "uuid", &uuid),
            "{uuid}: {resolved:?}"
        );
    }
}

#[test]
fn a_nan_in_a_column_of_the_key_is_refused_also_in_the_changes_of_an_update() {
    // The changes of an update resolve as a row: a `NaN` in a column of the key there is refused
    // too, with every payload, and one in a column out of the key is taken.
    let schema = schema();
    let floats = schema.get_table_by_name("floats").unwrap();
    for bits in [
        f64::NAN.to_bits(),
        0x7ff0_0000_0000_0001,
        0xfff8_0000_0000_0000,
    ] {
        let nan = f64::from_bits(bits);
        let changes = PageRow::new().with("x", PageValue::Number(nan));
        let resolved = row(&all(floats), changes).map(|mut row| row.remove("x").unwrap());
        assert!(refused(resolved, "floats", "x", ""), "{bits:x}");
        let changes = PageRow::new().with("y", PageValue::Number(nan));
        let resolved = row(&all(floats), changes).unwrap();
        assert!(matches!(resolved.get("y"), Some(Value::Float(y)) if y.is_nan()));
    }
}

#[test]
fn a_date_of_minus_zero_and_at_the_edges_is_its_timestamp() {
    // `getTime()` never gives `-0` (TimeClip), but a `-0` is the same instant, `0`.
    assert_eq!(
        resolved("kinds", "time", PageValue::Date(-0.0)),
        Ok(Value::Timestamp(0))
    );
    for edge in [8.64e15, -8.64e15] {
        assert_eq!(
            resolved("kinds", "time", PageValue::Date(edge)),
            Ok(Value::Timestamp(edge as i64))
        );
    }
    for out in [
        8.64e15 + 1.0,
        f64::INFINITY,
        f64::NEG_INFINITY,
        f64::MIN_POSITIVE,
    ] {
        let resolved = resolved("kinds", "time", PageValue::Date(out));
        assert!(refused(resolved, "kinds", "time", ""), "{out}");
    }
}
