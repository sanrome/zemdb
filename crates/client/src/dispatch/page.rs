//! The values of a page, as they come from JavaScript, which the dispatcher resolves against the
//! schema of their table when it runs the call that carries them: a value of JavaScript does not
//! always say the type of its column (a `number` may go to an `Int` or a `Float`, a `string` to a
//! `String` or a `Uuid`), and the schema, which says it, is in the client of the leader.

use serde::{Deserialize, Serialize};
use std::ops::Bound;
use zemdb_core::{DataType, TableSchema, Value};

use crate::api::row::columns;
use crate::{ClientError, Direction, Key, Row, Scan};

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

/// What `watch` reads in `table`.
pub(super) fn watch(table: &TableSchema, watch: super::Watch) -> Result<Read, ClientError> {
    match watch {
        super::Watch::Row(page) => key(table, page).map(Read::Row),
        super::Watch::Rows(page) => scan(table, page).map(Read::Rows),
    }
}

/// The row of `row` in `table`.
pub(super) fn row(table: &TableSchema, row: PageRow) -> Result<Row, ClientError> {
    let resolved = row.into_iter().map(|(name, value)| {
        let value = resolve(table, &name, value)?;
        Ok((name, value))
    });
    resolved.collect()
}

/// The key of `key` in `table`.
pub(super) fn key(table: &TableSchema, key: PageKey) -> Result<Key, ClientError> {
    let resolved = key.into_iter().map(|(name, value)| {
        let value = resolve(table, &name, value)?;
        Ok((name, value))
    });
    resolved.collect()
}

/// The scan of `scan` in `table`.
pub(super) fn scan(table: &TableSchema, scan: PageScan) -> Result<Scan, ClientError> {
    let bound = |bound: Bound<PageKey>| match bound {
        Bound::Included(bound) => key(table, bound).map(Bound::Included),
        Bound::Excluded(bound) => key(table, bound).map(Bound::Excluded),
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

/// The value of `value` in the column `name` of `table`, built as the API of Rust builds it: a
/// column that the table does not have, or a combination that the type of the column does not
/// take, is `InvalidOperation`, which names the table and the column, without the value. A value
/// already typed is left as it is, for the facade to check.
fn resolve(table: &TableSchema, name: &str, value: PageValue) -> Result<Value, ClientError> {
    if let PageValue::Typed(value) = value {
        // The facade checks it, as it checks a value of the API of Rust.
        return Ok(value);
    }
    let column = table
        .column_index(name)
        .and_then(|i| table.columns().get(i));
    let Some(column) = column else {
        let table = table.name();
        let message = format!("The table '{table}' has no column '{name}'");
        return Err(ClientError::InvalidOperation(message));
    };
    let data_type = column.data_type();
    let refused = |what: &str| {
        let table = table.name();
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
        (DataType::Float, PageValue::Number(number)) => {
            let in_key = table.primary_key().iter().any(|key| key == name);
            match in_key && number.is_nan() {
                true => Err(refused("NaN is not a value of a column of the key")),
                false => Ok(Value::from(number)),
            }
        }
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
