//! The values of a page, as they come from JavaScript, which the dispatcher resolves against the
//! schema of their table when it runs the call that carries them: a value of JavaScript does not
//! always say the type of its column (a `number` may go to an `Int` or a `Float`, a `string` to a
//! `String` or a `Uuid`), and the schema, which says it, is in the client of the leader.

use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::ops::Bound;
use zemdb_core::{DataType, TableSchema, Value};

use crate::api::row::columns;
use crate::{ClientError, Direction, Key, Row, Scan, TableHandle};

/// A value of a page: one case for each kind of value of JavaScript that goes to a column, and one
/// with a [`Value`] already typed, which the binary codec and the tests give.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum PageValue {
    /// `null`.
    Null,
    /// A `boolean`.
    Bool(bool),
    /// A `number`.
    Number(f64),
    /// A `bigint` within `i64`.
    BigInt(i64),
    /// A `string`.
    String(String),
    /// A `Uint8Array`.
    Bytes(Vec<u8>),
    /// A `Date`, by its milliseconds since the Unix epoch (`getTime()`), `NaN` if it is invalid.
    Date(f64),
    /// A value already of its type, which the resolution leaves as it is.
    Typed(Value),
}

impl PartialEq for PageValue {
    /// The same case with the same value: a `number` or a `Date` with the same bits.
    fn eq(&self, other: &Self) -> bool {
        use PageValue as V;
        match (self, other) {
            (V::Null, V::Null) => true,
            (V::Bool(a), V::Bool(b)) => a == b,
            (V::Number(a), V::Number(b)) | (V::Date(a), V::Date(b)) => a.to_bits() == b.to_bits(),
            (V::BigInt(a), V::BigInt(b)) => a == b,
            (V::String(a), V::String(b)) => a == b,
            (V::Bytes(a), V::Bytes(b)) => a == b,
            (V::Typed(a), V::Typed(b)) => a == b,
            _ => false,
        }
    }
}

impl Eq for PageValue {}

impl<T: Into<Value>> From<T> for PageValue {
    fn from(value: T) -> Self {
        Self::Typed(value.into())
    }
}

columns! {
    /// A row of a page, or the changes of an update: the values of the page of some columns of a
    /// table, by their names.
    PageRow,
    PageValue
}

columns! {
    /// A key of a page: the values of the page of the columns of a primary key, by their names.
    PageKey,
    PageValue
}

impl From<Row> for PageRow {
    fn from(row: Row) -> Self {
        row.into_iter().collect()
    }
}

impl From<Key> for PageKey {
    fn from(key: Key) -> Self {
        key.into_iter().collect()
    }
}

/// A scan of a page: a [`Scan`] whose bounds are keys of the page.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PageScan {
    /// Where the range starts.
    pub start: Bound<PageKey>,
    /// Where the range ends.
    pub end: Bound<PageKey>,
    /// The way the scan goes.
    pub direction: Direction,
    /// The most rows it gives.
    pub limit: Option<usize>,
    /// The columns of the rows it gives, each once, or every column of the table. It deserializes
    /// with at most `MAX_COLUMNS` names, as many as a table has columns.
    #[serde(default, deserialize_with = "crate::api::row::column_names")]
    pub columns: Option<Vec<String>>,
}

impl From<Scan> for PageScan {
    fn from(scan: Scan) -> Self {
        Self {
            start: scan.start.map(PageKey::from),
            end: scan.end.map(PageKey::from),
            direction: scan.direction,
            limit: scan.limit,
            columns: scan.columns,
        }
    }
}

/// What a subscription reads of its table, with the values of the page of its [`Watch`]
/// resolved.
///
/// [`Watch`]: super::Watch
#[derive(Debug)]
pub(super) enum Read {
    /// The row of a key.
    Row(Key),
    /// The rows of a scan.
    Rows(Scan),
}

/// The type of a column, and whether it is of the primary key.
#[derive(Debug, Clone, Copy)]
struct Column {
    data_type: DataType,
    in_key: bool,
}

/// What the resolution of some values of the page needs of their table, copied from the schema of
/// the replica at the call: its name, and the type of each column that those values name and the
/// table has. The values are resolved with it once the lock of the schema is let go, so that
/// building them (a string or the bytes of a `Uint8Array`, which may be of many MiB) copies
/// nothing under it.
#[derive(Debug)]
pub(super) struct Columns {
    table: String,
    columns: BTreeMap<String, Column>,
}

impl Columns {
    /// The columns `names` of `table`, those that it has.
    fn of<'a>(table: &TableSchema, names: impl IntoIterator<Item = &'a str>) -> Self {
        let primary_key = table.primary_key();
        let columns = names.into_iter().filter_map(|name| {
            let column = table.columns().get(table.column_index(name)?)?;
            let in_key = primary_key.iter().any(|key| key == name);
            let data_type = column.data_type();
            Some((name.to_string(), Column { data_type, in_key }))
        });
        Self {
            table: table.name().to_string(),
            columns: columns.collect(),
        }
    }
}

/// The columns of `table` that the values of the page `values` need, from the schema of the
/// replica now (those of a value already typed it does not need): a replica that is not open is
/// `RoomClosed`, and a table that its schema lacks, `InvalidOperation`.
pub(super) fn columns<'a>(
    table: &TableHandle,
    values: impl IntoIterator<Item = (&'a String, &'a PageValue)>,
) -> Result<Columns, ClientError> {
    let values = values.into_iter();
    let untyped = values.filter(|(_, value)| !matches!(value, PageValue::Typed(_)));
    let names = untyped.map(|(name, _)| name.as_str());
    table.resolve(|schema| Ok(Columns::of(schema, names)))
}

/// The values of the page of the bounds of `scan`.
pub(super) fn bounds(scan: &PageScan) -> impl Iterator<Item = (&String, &PageValue)> {
    fn bound(bound: &Bound<PageKey>) -> Option<&PageKey> {
        match bound {
            Bound::Included(key) | Bound::Excluded(key) => Some(key),
            Bound::Unbounded => None,
        }
    }
    let keys = bound(&scan.start).into_iter().chain(bound(&scan.end));
    keys.flat_map(|key| key.iter())
}

/// The values of the page of what `watch` reads.
pub(super) fn watched(watch: &super::Watch) -> Vec<(&String, &PageValue)> {
    match watch {
        super::Watch::Row(key) => key.iter().collect(),
        super::Watch::Rows(scan) => bounds(scan).collect(),
    }
}

/// What `watch` reads, resolved with `columns`.
pub(super) fn watch(columns: &Columns, watch: super::Watch) -> Result<Read, ClientError> {
    match watch {
        super::Watch::Row(page) => key(columns, page).map(Read::Row),
        super::Watch::Rows(page) => scan(columns, page).map(Read::Rows),
    }
}

/// The row of `row`, resolved with `columns`.
pub(super) fn row(columns: &Columns, row: PageRow) -> Result<Row, ClientError> {
    let resolved = row.into_iter().map(|(name, value)| {
        let value = resolve(columns, &name, value)?;
        Ok((name, value))
    });
    resolved.collect()
}

/// The key of `key`, resolved with `columns`.
pub(super) fn key(columns: &Columns, key: PageKey) -> Result<Key, ClientError> {
    let resolved = key.into_iter().map(|(name, value)| {
        let value = resolve(columns, &name, value)?;
        Ok((name, value))
    });
    resolved.collect()
}

/// The scan of `scan`, resolved with `columns`.
pub(super) fn scan(columns: &Columns, scan: PageScan) -> Result<Scan, ClientError> {
    let bound = |bound: Bound<PageKey>| match bound {
        Bound::Included(bound) => key(columns, bound).map(Bound::Included),
        Bound::Excluded(bound) => key(columns, bound).map(Bound::Excluded),
        Bound::Unbounded => Ok(Bound::Unbounded),
    };
    Ok(Scan {
        start: bound(scan.start)?,
        end: bound(scan.end)?,
        direction: scan.direction,
        limit: scan.limit,
        columns: scan.columns,
    })
}

/// The value of `value` in the column `name`, built as the API of Rust builds it: a column that
/// the table does not have, or a combination that the type of the column does not take, is
/// `InvalidOperation`, which names the table and the column, without the value. A value already
/// typed is left as it is, for the facade to check.
fn resolve(columns: &Columns, name: &str, value: PageValue) -> Result<Value, ClientError> {
    if let PageValue::Typed(value) = value {
        // The facade checks it, as it checks a value of the API of Rust.
        return Ok(value);
    }
    let table = &columns.table;
    let Some(&Column { data_type, in_key }) = columns.columns.get(name) else {
        let message = format!("The table '{table}' has no column '{name}'");
        return Err(ClientError::InvalidOperation(message));
    };
    let refused = |what: &str| {
        let message = format!("The column '{name}' of the table '{table}' is {data_type}: {what}");
        ClientError::InvalidOperation(message)
    };
    match (data_type, value) {
        (_, PageValue::Null) => Ok(Value::Null),
        (DataType::Int, PageValue::Number(number)) => match safe(number) {
            Some(int) => Ok(Value::Int(int)),
            None => Err(refused("the number is not a safe integer")),
        },
        (DataType::Int, PageValue::BigInt(int)) => Ok(Value::Int(int)),
        (DataType::Float, PageValue::Number(number)) => match in_key && number.is_nan() {
            true => Err(refused("NaN is not a value of a column of the key")),
            false => Ok(Value::from(number)),
        },
        (DataType::Timestamp, PageValue::Date(time)) => match valid(time) {
            Some(time) => Ok(Value::Timestamp(time)),
            None => Err(refused("the Date is invalid")),
        },
        (DataType::Uuid, PageValue::String(uuid)) => match Value::parse_uuid(&uuid) {
            Some(uuid) => Ok(Value::Uuid(uuid)),
            None => Err(refused("the string is not a UUID")),
        },
        (DataType::String, PageValue::String(string)) => Ok(Value::from(string)),
        (DataType::Bytes, PageValue::Bytes(bytes)) => Ok(Value::Bytes(bytes.into())),
        (DataType::Bool, PageValue::Bool(bool)) => Ok(Value::Bool(bool)),
        (_, value) => Err(refused(&format!("it takes no {}", kind(&value)))),
    }
}

/// The largest integer that a `number` holds exactly, `Number.MAX_SAFE_INTEGER`.
const MAX_SAFE_INTEGER: f64 = 9_007_199_254_740_991.0;

/// The integer of `number`, if it is a safe integer (`Number.isSafeInteger`; `-0` is `0`).
fn safe(number: f64) -> Option<i64> {
    let safe = number.fract() == 0.0 && number.abs() <= MAX_SAFE_INTEGER;
    // Exact: an integer within ±(2⁵³−1) is an `i64`.
    safe.then_some(number as i64)
}

/// The most milliseconds from the Unix epoch, either way, of a valid `Date`.
const MAX_DATE: f64 = 8.64e15;

/// The milliseconds of a valid `Date`, from those of `time`: an integer within ±8.64·10¹⁵, which
/// an invalid one (`NaN`) is not.
fn valid(time: f64) -> Option<i64> {
    let valid = time.fract() == 0.0 && time.abs() <= MAX_DATE;
    // Exact: an integer within ±8.64·10¹⁵ is an `i64`.
    valid.then_some(time as i64)
}

/// What `value` is, in the words of JavaScript.
fn kind(value: &PageValue) -> &'static str {
    match value {
        PageValue::Null => "null",
        PageValue::Bool(_) => "boolean",
        PageValue::Number(_) => "number",
        PageValue::BigInt(_) => "bigint",
        PageValue::String(_) => "string",
        PageValue::Bytes(_) => "Uint8Array",
        PageValue::Date(_) => "Date",
        PageValue::Typed(_) => "typed value",
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
#[path = "tests/page.rs"]
mod tests;
