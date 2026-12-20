//! The publication of the codec of objects of JavaScript: each message that the dispatcher
//! publishes for the page, as an object that its Worker posts by structured clone, and what the
//! codec keeps of the commands of the page to name the table of a value that does not fit in
//! JavaScript.
//!
//! A message for the page is an object with its `type`:
//!
//! - `reply`, with the `id` of its command, and its `value` or its `error`; the reply of a
//!   command that gives nothing has neither;
//! - `value`, with its `subscription`, and its `value` or its `error`;
//! - `ended`, with its `subscription`;
//! - `token`, with its `request`, its `clientId` and its `roomId`;
//! - `released`, with its `roomId`, which the front of the tab keeps for itself today (it ends the
//!   subscriptions of the room with their `ended`), and posts only if it ever lets one through.
//!
//! A value is the client id, a string; the id of a subscription, a `number`; a row or a key, an
//! object with the values of its columns, by their names; the rows of a scan, an array of them;
//! a row that the replica lacks, `null`; and the diagnosis of a room, an object whose `headSeq`
//! and `epoch` are `bigint`s, whose counts are `number`s, and whose `worker` is `null` without
//! one. The value of a column: `null`, a `boolean`, a `number` for a `Float`, a `string` for a
//! `String`, and for a `Uuid` in lowercase with hyphens, a `Uint8Array` for `Bytes` (a copy, out
//! of the memory of the module), a `Date` for a `Timestamp`, and for an `Int` a `number` or a
//! `bigint`, by the mode of the page. In the mode `number`, an `Int` past ±(2⁵³−1) makes the read
//! fail with `OutOfRange`, as a `Timestamp` past the range of a `Date` (±8.64·10¹⁵ ms) does in
//! both: it names the table and the column, and never gives a value rounded.
//!
//! An error is an object with its `code`, its `message` and its `details` ([`ERROR_CODES`]).
//!
//! What it keeps, to name the table of a value: of each command of a table in flight, its table,
//! until its reply; of each subscription, its table, until its `ended`, the reply to its
//! `unwatch`, the `released` of its room or the reply to the `shutdown` of the page, whatever they
//! answer, as the front of the tab ends it then. Besides, the mode of an `open` in flight, until its
//! reply, and then the mode of the page, as long as the Worker lives; and an entry of a fixed size
//! for each `unwatch` and each `shutdown` in flight, until its reply.

use js_sys::{Array, Date, Object, Reflect, Uint8Array};
use std::cell::RefCell;
use std::collections::HashMap;
use wasm_bindgen::JsValue;
use zemdb_core::Value;

use super::objects::{read_object, Int64, PAGE_TAB};
use super::{Answer, Command, Message, Notice, Reply, Request, Table};
use crate::{ClientError, Freshness, Rejection, RoomStatus, Violation, WorkerStatus};

/// The codes of the errors that reach the page: one of each variant of [`ClientError`], and two
/// of the package: `OutOfRange`, a value that does not fit in JavaScript, which the codec gives;
/// and `Terminated`, the Worker of the page no longer runs, which only the package gives.
pub const ERROR_CODES: [&str; 17] = [
    "Config",
    "Storage",
    "RoomClosed",
    "Network",
    "FailedClosed",
    "ConstraintViolation",
    "RowMissing",
    "OutcomeUnknown",
    "Validation",
    "InvalidOperation",
    "Crypto",
    "Decryption",
    "PrecheckFailed",
    "Offline",
    "InUse",
    "OutOfRange",
    "Terminated",
];

/// The codec of objects of JavaScript: what it keeps of the commands of the page, which it reads
/// ([`Objects::read`]) and whose messages it builds ([`Objects::message`]).
#[derive(Default)]
pub(super) struct Objects {
    kept: RefCell<Kept>,
}

/// What the codec keeps: the mode of the page, once its `open` opened, what each command in
/// flight that it needs leaves, by its id, and the table of each subscription, by its id.
#[derive(Default)]
struct Kept {
    int64: Int64,
    commands: HashMap<u64, Pending>,
    subscriptions: HashMap<u64, Table>,
}

/// What a command in flight leaves for its reply.
enum Pending {
    /// A call on a table: its table.
    Table(Table),
    /// A subscription: its table, which it keeps once it subscribed.
    Watch(Table),
    /// The end of a subscription.
    Unwatch(u64),
    /// The open, with the mode of the page.
    Open(Int64),
    /// The shutdown.
    Shutdown,
}

impl Objects {
    /// Reads `data`, a message of the page: `None` if it is not one; else its command and what
    /// goes next to it, or the reply that its error gets.
    pub(super) fn read(&self, data: &JsValue) -> Option<Result<(Command, JsValue), Reply>> {
        let (id, read) = read_object(data)?;
        let read = match read {
            Ok(read) => read,
            Err(err) => {
                let result = Err(err);
                return Some(Err(Reply {
                    tab: PAGE_TAB,
                    id,
                    result,
                }));
            }
        };
        let pending = match &read.command.request {
            Request::Table(table, _) => Some(Pending::Table(table.clone())),
            Request::Watch(table, _) => Some(Pending::Watch(table.clone())),
            Request::Unwatch(subscription) => Some(Pending::Unwatch(*subscription)),
            Request::Open(_) => read.int64.map(Pending::Open),
            Request::Shutdown => Some(Pending::Shutdown),
            _ => None,
        };
        if let Some(pending) = pending {
            self.kept.borrow_mut().commands.insert(id, pending);
        }
        Some(Ok((read.command, read.beside)))
    }

    /// `message` as an object for the page, with what the codec keeps let go as it says.
    pub(super) fn message(&self, message: Message) -> JsValue {
        let mut kept = self.kept.borrow_mut();
        match message {
            Message::Reply(Reply { id, result, .. }) => {
                let table = kept.replied(id, &result);
                let name = table.as_ref().map_or("", |table| table.name.as_str());
                let mut fields = vec![("type", "reply".into()), ("id", number(id))];
                fields.push(outcome(result, kept.int64, name));
                object(&fields)
            }
            Message::Notice(Notice::Value {
                subscription,
                value,
                ..
            }) => {
                let of = kept.subscriptions.get(&subscription);
                let name = of.map_or("", |table| table.name.as_str());
                let mut fields = vec![("type", "value".into())];
                fields.push(("subscription", number(subscription)));
                fields.push(outcome(value, kept.int64, name));
                object(&fields)
            }
            Message::Notice(Notice::Ended { subscription, .. }) => {
                kept.subscriptions.remove(&subscription);
                let subscription = ("subscription", number(subscription));
                object(&[("type", "ended".into()), subscription])
            }
            Message::Notice(Notice::Token {
                request,
                client_id,
                room_id,
                ..
            }) => object(&[
                ("type", "token".into()),
                ("request", number(request)),
                ("clientId", client_id.as_str().into()),
                ("roomId", room_id.as_str().into()),
            ]),
            Message::Notice(Notice::Released { room_id, .. }) => {
                let subscriptions = &mut kept.subscriptions;
                subscriptions.retain(|_, table| table.room_id != room_id);
                object(&[
                    ("type", "released".into()),
                    ("roomId", room_id.as_str().into()),
                ])
            }
        }
    }
}

impl Kept {
    /// What the command `id` left, now that `result` replies it: the table of a call on a table,
    /// to name; the subscription of a `watch` that subscribed, kept; that of an `unwatch` and
    /// those of a `shutdown`, let go, whatever they answer; and the mode of an `open` that
    /// opened, taken.
    fn replied(&mut self, id: u64, result: &Result<Answer, ClientError>) -> Option<Table> {
        match (self.commands.remove(&id)?, result) {
            (Pending::Table(table), _) => return Some(table),
            (Pending::Watch(table), Ok(Answer::Subscription(subscription))) => {
                self.subscriptions.insert(*subscription, table);
            }
            (Pending::Unwatch(subscription), _) => {
                self.subscriptions.remove(&subscription);
            }
            (Pending::Open(int64), Ok(_)) => self.int64 = int64,
            (Pending::Shutdown, _) => self.subscriptions.clear(),
            _ => {}
        }
        None
    }
}

/// An object with `fields`, by their names: without those that are `undefined`.
fn object(fields: &[(&str, JsValue)]) -> JsValue {
    let object = Object::new();
    for (name, value) in fields.iter().filter(|(_, value)| !value.is_undefined()) {
        // Setting a property of a new object does not throw.
        drop(Reflect::set(&object, &JsValue::from_str(name), value));
    }
    object.into()
}

/// An id, a count of the dispatcher or of the page, as a `number`.
fn number(id: u64) -> JsValue {
    JsValue::from_f64(id as f64)
}

/// The field of what a command or a subscription gave: its `value`, or its `error`, also that of a
/// value that does not fit in JavaScript, of a column of the table `table`; its `value` is
/// `undefined`, which leaves it out, for one that gives nothing.
fn outcome(
    result: Result<Answer, ClientError>,
    int64: Int64,
    table: &str,
) -> (&'static str, JsValue) {
    let value = result
        .map_err(|err| error(&err))
        .and_then(|answer| answer_of(&answer, int64, table));
    match value {
        Ok(value) => ("value", value),
        Err(error) => ("error", error),
    }
}

/// `answer` for the page, or the error of a value of it that does not fit.
fn answer_of(answer: &Answer, int64: Int64, table: &str) -> Result<JsValue, JsValue> {
    let columns = |columns: &mut dyn Iterator<Item = (&String, &Value)>| {
        let entries = Array::new();
        for (column, value) in columns {
            let value = value_of(value, int64, table, column)?;
            entries.push(&Array::of2(&column.into(), &value));
        }
        // By `CreateDataProperty`: a column named `__proto__` is a property like the others.
        Ok::<_, JsValue>(Object::from_entries(&entries)?.into())
    };
    Ok(match answer {
        Answer::Done => JsValue::UNDEFINED,
        Answer::ClientId(client_id) => client_id.as_str().into(),
        Answer::Status(status) => status_of(status),
        Answer::Row(None) => JsValue::NULL,
        Answer::Row(Some(row)) => columns(&mut row.iter())?,
        Answer::Rows(rows) => {
            let array = Array::new();
            for row in rows {
                array.push(&columns(&mut row.iter())?);
            }
            array.into()
        }
        Answer::Key(key) => columns(&mut key.iter())?,
        Answer::Subscription(subscription) => number(*subscription),
    })
}

/// The largest integer that a `number` holds exactly, `Number.MAX_SAFE_INTEGER`.
const MAX_SAFE_INTEGER: u64 = 9_007_199_254_740_991;

/// The most milliseconds from the Unix epoch, either way, of a valid `Date`.
const MAX_DATE: u64 = 8_640_000_000_000_000;

/// `value`, of `column` of `table`, for the page: `OutOfRange` for one that does not fit.
fn value_of(value: &Value, int64: Int64, table: &str, column: &str) -> Result<JsValue, JsValue> {
    Ok(match value {
        Value::Null => JsValue::NULL,
        Value::Bool(bool) => JsValue::from_bool(*bool),
        Value::Int(int) => match int64 {
            Int64::BigInt => JsValue::from(*int),
            Int64::Number if int.unsigned_abs() <= MAX_SAFE_INTEGER => number_of(*int),
            Int64::Number => return Err(out_of_range(table, column, "a number")),
        },
        Value::Float(float) => JsValue::from_f64(*float),
        Value::Timestamp(time) if time.unsigned_abs() <= MAX_DATE => {
            Date::new(&number_of(*time)).into()
        }
        Value::Timestamp(_) => return Err(out_of_range(table, column, "a Date")),
        Value::String(string) => JsValue::from_str(string),
        Value::Bytes(bytes) => Uint8Array::from(&bytes[..]).into(),
        // In lowercase, with hyphens.
        Value::Uuid(_) => JsValue::from_str(&value.to_string()),
    })
}

/// `int`, within ±(2⁵³−1), as a `number`: exact.
fn number_of(int: i64) -> JsValue {
    JsValue::from_f64(int as f64)
}

/// The `OutOfRange` of a value of `column` of `table` that does not fit in `what`.
fn out_of_range(table: &str, column: &str, what: &str) -> JsValue {
    let message = format!(
        "The column '{column}' of the table '{table}' has a value past the range of {what}"
    );
    let details = object(&[("table", table.into()), ("column", column.into())]);
    let code = ("code", "OutOfRange".into());
    object(&[code, ("message", message.into()), ("details", details)])
}

/// The diagnosis of a room, for the page: every field, so a new one does not build without its
/// property.
fn status_of(status: &RoomStatus) -> JsValue {
    let RoomStatus {
        head_seq,
        epoch,
        registered,
        failed_closed,
        writes_in_flight,
        retained,
        worker,
        watches,
    } = status;
    object(&[
        ("headSeq", JsValue::from(head_seq.get())),
        ("epoch", JsValue::from(*epoch)),
        ("registered", (*registered).into()),
        ("failedClosed", (*failed_closed).into()),
        ("writesInFlight", number(*writes_in_flight as u64)),
        ("retained", number(*retained as u64)),
        ("worker", worker.as_ref().map_or(JsValue::NULL, worker_of)),
        ("watches", number(*watches as u64)),
    ])
}

/// The diagnosis of the worker of a room, for the page: every field, as for the room.
fn worker_of(worker: &WorkerStatus) -> JsValue {
    let WorkerStatus {
        freshness,
        effective,
        stream_open,
        running,
        connected,
        last_error,
    } = worker;
    object(&[
        ("freshness", mode(*freshness).into()),
        ("effective", mode(*effective).into()),
        ("streamOpen", (*stream_open).into()),
        ("running", (*running).into()),
        (
            "connected",
            connected.map_or(JsValue::NULL, JsValue::from_bool),
        ),
        (
            "lastError",
            last_error.as_ref().map_or(JsValue::NULL, error),
        ),
    ])
}

/// The name of `freshness`, as the page gives it.
fn mode(freshness: Freshness) -> &'static str {
    match freshness {
        Freshness::Live => "live",
        Freshness::Periodic => "periodic",
        Freshness::Manual => "manual",
    }
}

/// `err` for the page: its code, its message and its details.
pub(super) fn error(err: &ClientError) -> JsValue {
    let (code, details) = code(err);
    object(&[
        ("code", code.into()),
        ("message", err.to_string().into()),
        ("details", object(&details)),
    ])
}

/// The code of `err`, one of [`ERROR_CODES`], and its details: the room, or the constraint that a
/// write would break and its kind.
fn code(err: &ClientError) -> (&'static str, Vec<(&'static str, JsValue)>) {
    let room = |room_id: &zemdb_core::RoomId| vec![("roomId", room_id.as_str().into())];
    match err {
        ClientError::Config(_) => ("Config", Vec::new()),
        ClientError::Storage(_) => ("Storage", Vec::new()),
        ClientError::RoomClosed(room_id) => ("RoomClosed", room(room_id)),
        ClientError::Network(_) => ("Network", Vec::new()),
        ClientError::FailedClosed(room_id) => ("FailedClosed", room(room_id)),
        ClientError::ConstraintViolation(violation) => {
            ("ConstraintViolation", violation_of(violation))
        }
        ClientError::RowMissing => ("RowMissing", Vec::new()),
        ClientError::OutcomeUnknown => ("OutcomeUnknown", Vec::new()),
        ClientError::Validation(_) => ("Validation", Vec::new()),
        ClientError::InvalidOperation(_) => ("InvalidOperation", Vec::new()),
        ClientError::Crypto(_) => ("Crypto", Vec::new()),
        ClientError::Decryption(_) => ("Decryption", Vec::new()),
        ClientError::PrecheckFailed(Rejection::Constraint(violation)) => {
            ("PrecheckFailed", violation_of(violation))
        }
        ClientError::PrecheckFailed(Rejection::RowMissing) => {
            ("PrecheckFailed", vec![("violation", "rowMissing".into())])
        }
        ClientError::Offline(room_id) => ("Offline", room(room_id)),
        ClientError::InUse(_) => ("InUse", Vec::new()),
    }
}

/// The details of `violation`: its kind, and its constraint, for one that has a name.
fn violation_of(violation: &Violation) -> Vec<(&'static str, JsValue)> {
    let named = |kind: &str, constraint: &str| {
        vec![
            ("violation", kind.into()),
            ("constraint", constraint.into()),
        ]
    };
    match violation {
        Violation::Unique { constraint } => named("unique", constraint),
        Violation::ForeignKey { constraint } => named("foreignKey", constraint),
        Violation::Restrict { constraint } => named("restrict", constraint),
        Violation::Duplicate => vec![("violation", "duplicate".into())],
        Violation::NotOwner => vec![("violation", "notOwner".into())],
    }
}

#[cfg(test)]
#[path = "tests/posted.rs"]
mod tests;
