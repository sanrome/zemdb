//! The codec of objects of JavaScript of the boundary between a page and the entry point of its
//! Worker: a message of the page is a plain object, by structured clone, which it reads as a
//! [`Command`] with values of the page ([`PageValue`]), which the leader resolves against the
//! schema of their table.
//!
//! A message is an object with its `id`, a `number` that is a safe integer, not negative, and its
//! `type`, the name of its command, with the fields of the command, by their names in camelCase:
//!
//! - `open`, with `options`: `server`, `person` and `directory`, strings; `share` and `precheck`,
//!   booleans; `int64`, `'number'` (by default) or `'bigint'`, the mode of the page; `freshness`,
//!   `'live'`, `'periodic'` or `'manual'`; `writeTimeout`, `backoffBase`, `backoffMax`,
//!   `heartbeatInterval`, `retryBase`, `retryMax`, `eventsRetry` and `idleTimeout`, in
//!   milliseconds; `maxSnapshotBytes` and `maxStreams`. Each but the first three may be absent,
//!   and takes then the value of [`DispatchConfig::new`];
//! - `clientId` and `shutdown`;
//! - `room`, `close`, `discard`, `status`, `sync`, `setFreshness` (with `freshness`), `setKey`
//!   (with `key`, the key, which goes next to the command) and `removeKey`, with `roomId`;
//! - `get` (with `key`), `scan` (with `scan`), `insert` (with `row`), `update` (with `key` and
//!   `changes`), `delete` (with `key`), `watch` (with `key`) and `watchScan` (with `scan`), with
//!   `roomId` and `table`;
//! - `unwatch` and `confirm`, with `subscription`; and `token`, with `request` and `token`, a
//!   string or `null`.
//!
//! A row, a key and the changes of an update are objects with the values of their columns, by
//! their names; a scan, an object with `from` and `to` (each with its `key` and whether it is
//! `exclusive`), `backward`, `limit` and `columns`, each of which may be absent. A property whose
//! value is `undefined` counts as absent, in a row, a key and the changes, and in every field.
//!
//! What it reads, and what it does not:
//!
//! - anything that is not an object with an `id` is not a message: it gets no reply;
//! - a message whose shape does not convert (a field that it lacks or of another type, a name of a
//!   table or of a column, an id of a room or a name of the columns of a scan with a lone
//!   surrogate, which would name something else, a `limit` that is not an integer up to
//!   `u32::MAX`) is `Config`;
//! - a value of a column that cannot be represented (a string with a lone surrogate, a `bigint`
//!   past `i64`, a value of no column, as an array or a plain object) is `InvalidOperation`, with
//!   its table and its column, never the value;
//! - before it copies anything to the memory of the module, it adds up the exact UTF-8 bytes of
//!   the strings it would copy, as it checks them for lone surrogates, and those of the
//!   `Uint8Array`s, against [`MAX_COMMAND_BYTES`], and counts each row, key and list of columns
//!   against [`MAX_COLUMNS`]: past either, `Config`. It reads the message twice: the first time it
//!   measures and checks, and copies nothing; the second, it copies.

use js_sys::{Array, Date, JsString, Object, Reflect, Uint8Array};
use std::ops::Bound;
use std::time::Duration;
use wasm_bindgen::{JsCast, JsValue};
use zemdb_core::schema::MAX_COLUMNS;
use zemdb_core::RoomId;

use super::{
    Command, DispatchConfig, PageKey, PageRow, PageScan, PageValue, Request, RoomCall, Table,
    TableCall, Watch, MAX_COMMAND_BYTES,
};
use crate::{ClientError, Direction, Freshness};

/// The tab of the page, in the commands that the codec reads: the page of a Worker is one tab.
pub const PAGE_TAB: u64 = 1;

/// How the page takes an `Int` of a column: as a `number`, and a read of one past ±(2⁵³−1) fails,
/// or as a `bigint`. It goes in the `open` of the page, and is of its tab, not of the client.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Int64 {
    /// As a `number`.
    #[default]
    Number,
    /// As a `bigint`.
    BigInt,
}

/// A message of the page, read: its command, what goes next to it (the key of a `setKey`, and
/// `undefined` for every other), and the mode of its page, for an `open`.
#[derive(Debug)]
pub struct Read {
    /// The command, of the tab of the page ([`PAGE_TAB`]).
    pub command: Command,
    /// What goes next to the command.
    pub beside: JsValue,
    /// The mode of the page, for an `open`.
    pub int64: Option<Int64>,
}

/// Reads `data`, a message of the page: `None` if it is not a message of the codec; else its id,
/// and its command, or the error that the id gets.
pub fn read_object(data: &JsValue) -> Option<(u64, Result<Read, ClientError>)> {
    let id = id(data)?;
    let measured = Reader::new(false).message(data, id);
    Some((
        id,
        measured.and_then(|_| Reader::new(true).message(data, id)),
    ))
}

/// The id of a message: its `id`, a safe integer that is not negative.
fn id(data: &JsValue) -> Option<u64> {
    if !data.is_object() {
        return None;
    }
    let id = field(data, "id")?.as_f64()?;
    whole(id, MAX_SAFE).map(|id| id as u64)
}

/// The largest safe integer of JavaScript, 2⁵³−1.
const MAX_SAFE: f64 = 9_007_199_254_740_991.0;

/// `number` as an integer from 0 to `max`, if it is one.
fn whole(number: f64, max: f64) -> Option<f64> {
    (number.fract() == 0.0 && (0.0..=max).contains(&number)).then_some(number)
}

/// `name` of `object`, unless it is `undefined`: as absent.
fn field(object: &JsValue, name: &str) -> Option<JsValue> {
    let value = Reflect::get(object, &JsValue::from_str(name)).ok()?;
    (!value.is_undefined()).then_some(value)
}

/// `name` of `object`, which the message needs: `Config` if it lacks it.
fn needed(object: &JsValue, name: &str) -> Result<JsValue, ClientError> {
    field(object, name).ok_or_else(|| config(format!("The message has no '{name}'")))
}

fn config(why: String) -> ClientError {
    ClientError::Config(why)
}

/// A string of a message that reads as text: one without a lone surrogate, or one with one.
enum Text {
    Valid(String),
    Lone,
}

/// What reads a message: the bytes it may still copy, and whether it copies or only measures.
struct Reader {
    left: usize,
    copies: bool,
}

impl Reader {
    fn new(copies: bool) -> Self {
        Self {
            left: MAX_COMMAND_BYTES,
            copies,
        }
    }

    /// Takes `bytes` of what the reader may copy: `Config` past [`MAX_COMMAND_BYTES`].
    fn take(&mut self, bytes: usize) -> Result<(), ClientError> {
        self.left = self.left.checked_sub(bytes).ok_or_else(|| {
            config(format!(
                "The message is longer than {MAX_COMMAND_BYTES} bytes"
            ))
        })?;
        Ok(())
    }

    /// `string` as text, and its UTF-8 bytes taken, which it measures as it checks it for a lone
    /// surrogate: with nothing copied while it measures.
    fn text(&mut self, string: &JsString) -> Result<Text, ClientError> {
        if !self.copies {
            // A UTF-16 unit is at least one byte of UTF-8: one longer than what is left is not
            // read.
            if string.length() as usize > self.left {
                self.take(usize::MAX)?;
            }
            let mut bytes = 0;
            for unit in char::decode_utf16(string.iter()) {
                match unit {
                    Ok(char) => bytes += char.len_utf8(),
                    Err(_) => return Ok(Text::Lone),
                }
            }
            self.take(bytes)?;
            return Ok(Text::Valid(String::new()));
        }
        // Checked as it was measured.
        Ok(Text::Valid(String::from(string)))
    }

    /// The bytes of `array`, taken.
    fn bytes(&mut self, array: &Uint8Array) -> Result<Vec<u8>, ClientError> {
        let length = array.byte_length();
        self.take(length as usize)?;
        if !self.copies {
            return Ok(Vec::new());
        }
        // No more than what was measured, also of a view whose length follows its buffer.
        Ok(array.subarray(0, length).to_vec())
    }

    /// `value`, a string that names something (`what`): `Config` if it is not one, or if it has
    /// a lone surrogate, as it would name something else.
    fn name(&mut self, value: &JsValue, what: &dyn Fn() -> String) -> Result<String, ClientError> {
        let Some(string) = value.dyn_ref::<JsString>().filter(|_| value.is_string()) else {
            return Err(config(format!("The {} is not a string", what())));
        };
        match self.text(string)? {
            Text::Valid(name) => Ok(name),
            Text::Lone => Err(config(format!("The {} has a lone surrogate", what()))),
        }
    }

    /// The command of `message`, of the id `id`.
    fn message(&mut self, message: &JsValue, id: u64) -> Result<Read, ClientError> {
        let (mut beside, mut int64) = (JsValue::UNDEFINED, None);
        let kind = word(&needed(message, "type")?);
        let subscription = || number(&needed(message, "subscription")?, "subscription");
        let room =
            |reader: &mut Self, call| reader.room_id(message).map(|id| Request::Room(id, call));
        let request = match kind.as_deref().unwrap_or_default() {
            "open" => {
                let (config, mode) = self.options(&needed(message, "options")?)?;
                int64 = Some(mode);
                Request::Open(Box::new(config))
            }
            "clientId" => Request::ClientId,
            "shutdown" => Request::Shutdown,
            "room" => room(self, RoomCall::Open)?,
            "close" => room(self, RoomCall::Close)?,
            "discard" => room(self, RoomCall::Discard)?,
            "status" => room(self, RoomCall::Status)?,
            "sync" => room(self, RoomCall::Sync)?,
            "setFreshness" => {
                let mode = freshness(&needed(message, "freshness")?)?;
                room(self, RoomCall::SetFreshness(mode))?
            }
            "setKey" => {
                let room_id = self.room_id(message)?;
                beside = needed(message, "key")?;
                Request::Key(room_id)
            }
            "removeKey" => Request::RemoveKey(self.room_id(message)?),
            "unwatch" => Request::Unwatch(subscription()?),
            "confirm" => Request::Confirm(subscription()?),
            "token" => {
                let request = number(&needed(message, "request")?, "request")?;
                let token = field(message, "token").filter(|token| !token.is_null());
                let token = token
                    .map(|token| self.name(&token, &|| "token".into()))
                    .transpose()?;
                Request::Token(request, token)
            }
            call => self.table_call(message, call)?,
        };
        let command = Command {
            tab: PAGE_TAB,
            id,
            request,
        };
        Ok(Read {
            command,
            beside,
            int64,
        })
    }

    /// The request on a table of a message of the type `call`: `Config` if it is of no command.
    fn table_call(&mut self, message: &JsValue, call: &str) -> Result<Request, ClientError> {
        const CALLS: [&str; 7] = [
            "get",
            "scan",
            "insert",
            "update",
            "delete",
            "watch",
            "watchScan",
        ];
        if !CALLS.contains(&call) {
            return Err(config("The message is of no command".to_string()));
        }
        let room_id = self.room_id(message)?;
        let named = needed(message, "table")?;
        let name = self.name(&named, &|| "table".into())?;
        let table = Table { room_id, name };
        let key = |reader: &mut Self| reader.key(&needed(message, "key")?, &named);
        let row = |reader: &mut Self, name| reader.row(&needed(message, name)?, &named);
        let scan = match field(message, "scan") {
            Some(scan) if matches!(call, "scan" | "watchScan") => self.scan(&scan, &named)?,
            _ => PageScan::from(crate::Scan::new()),
        };
        let call = match call {
            "get" => TableCall::Get(key(self)?),
            "scan" => TableCall::Scan(scan),
            "insert" => TableCall::Insert(row(self, "row")?),
            "update" => TableCall::Update(key(self)?, row(self, "changes")?),
            "delete" => TableCall::Delete(key(self)?),
            "watch" => return Ok(Request::Watch(table, Watch::Row(key(self)?))),
            _ => return Ok(Request::Watch(table, Watch::Rows(scan))),
        };
        Ok(Request::Table(table, call))
    }

    /// The `roomId` of `message`: `Config` if it is not the id of a room.
    fn room_id(&mut self, message: &JsValue) -> Result<RoomId, ClientError> {
        let id = self.name(&needed(message, "roomId")?, &|| "id of the room".into())?;
        // Nothing is copied while the reader measures: any valid id stands for it.
        let id = if self.copies { id } else { "_".to_string() };
        RoomId::new(id).map_err(|err| config(err.to_string()))
    }

    /// The values of the columns of `object`, of the table `table` (by the string of its name,
    /// which its errors copy: nothing else is copied while the reader measures).
    fn columns(
        &mut self,
        object: &JsValue,
        table: &JsValue,
    ) -> Result<Vec<(String, PageValue)>, ClientError> {
        if !plain(object) {
            let why = format!("A row of the table '{}' is not an object", named(table));
            return Err(config(why));
        }
        // Every property counts, also one whose value is `undefined`.
        let names = Object::keys(object.unchecked_ref::<Object>());
        if names.length() as usize > MAX_COLUMNS {
            let table = named(table);
            let why = format!("A row of the table '{table}' has more than {MAX_COLUMNS} columns");
            return Err(config(why));
        }
        let mut columns = Vec::new();
        for name in names.iter() {
            let value = Reflect::get(object, &name).unwrap_or(JsValue::UNDEFINED);
            if value.is_undefined() {
                continue;
            }
            let column = self.name(&name, &|| column_of(table))?;
            let value = self.value(&value, table, &name)?;
            columns.push((column, value));
        }
        Ok(columns)
    }

    fn row(&mut self, object: &JsValue, table: &JsValue) -> Result<PageRow, ClientError> {
        Ok(self.columns(object, table)?.into_iter().collect())
    }

    fn key(&mut self, object: &JsValue, table: &JsValue) -> Result<PageKey, ClientError> {
        Ok(self.columns(object, table)?.into_iter().collect())
    }

    /// `value`, of `column` of `table` (the strings of their names), as a value of the page:
    /// `InvalidOperation` for one that cannot be represented, with the table and the column,
    /// never the value.
    fn value(
        &mut self,
        value: &JsValue,
        table: &JsValue,
        column: &JsValue,
    ) -> Result<PageValue, ClientError> {
        let invalid = |what: &str| {
            let (table, column) = (named(table), named(column));
            let why = format!("The column '{column}' of the table '{table}' takes no {what}");
            ClientError::InvalidOperation(why)
        };
        if value.is_null() {
            return Ok(PageValue::Null);
        }
        if let Some(value) = value.as_bool() {
            return Ok(PageValue::Bool(value));
        }
        if let Some(value) = value.as_f64() {
            return Ok(PageValue::Number(value));
        }
        if value.is_bigint() {
            let value = i64::try_from(value.clone()).map_err(|_| invalid("bigint past 64 bits"))?;
            return Ok(PageValue::BigInt(value));
        }
        if let Some(string) = value.dyn_ref::<JsString>().filter(|_| value.is_string()) {
            return match self.text(string)? {
                Text::Valid(string) => Ok(PageValue::String(string)),
                Text::Lone => Err(invalid("string with a lone surrogate")),
            };
        }
        if let Some(array) = value.dyn_ref::<Uint8Array>() {
            return Ok(PageValue::Bytes(self.bytes(array)?));
        }
        if let Some(date) = value.dyn_ref::<Date>() {
            return Ok(PageValue::Date(date.get_time()));
        }
        Err(invalid("value of this kind"))
    }

    /// The scan of `object`, of the table `table`.
    fn scan(&mut self, object: &JsValue, table: &JsValue) -> Result<PageScan, ClientError> {
        if !plain(object) {
            let table = named(table);
            return Err(config(format!(
                "A scan of the table '{table}' is not an object"
            )));
        }
        let mut scan = PageScan::from(crate::Scan::new());
        scan.start = self.bound(object, "from", table)?;
        scan.end = self.bound(object, "to", table)?;
        if flag(object, "backward")?.unwrap_or(false) {
            scan.direction = Direction::Backward;
        }
        if let Some(limit) = field(object, "limit") {
            let limit = limit
                .as_f64()
                .and_then(|limit| whole(limit, u32::MAX as f64));
            let not = || {
                config(format!(
                    "The limit of a scan is not an integer to {}",
                    u32::MAX
                ))
            };
            scan.limit = Some(limit.ok_or_else(not)? as usize);
        }
        if let Some(columns) = field(object, "columns") {
            scan.columns = Some(self.names(&columns, table)?);
        }
        Ok(scan)
    }

    /// The bound `name` of the scan `object`: its `key`, and whether it is `exclusive`.
    fn bound(
        &mut self,
        object: &JsValue,
        name: &str,
        table: &JsValue,
    ) -> Result<Bound<PageKey>, ClientError> {
        let Some(bound) = field(object, name) else {
            return Ok(Bound::Unbounded);
        };
        if !plain(&bound) {
            return Err(config(format!("The '{name}' of a scan is not an object")));
        }
        let key = self.key(&needed(&bound, "key")?, table)?;
        Ok(match flag(&bound, "exclusive")?.unwrap_or(false) {
            true => Bound::Excluded(key),
            false => Bound::Included(key),
        })
    }

    /// The names of the columns of a scan, `array`.
    fn names(&mut self, array: &JsValue, table: &JsValue) -> Result<Vec<String>, ClientError> {
        let Some(array) = array.dyn_ref::<Array>() else {
            let why = format!(
                "The columns of a scan of '{}' are not an array",
                named(table)
            );
            return Err(config(why));
        };
        if array.length() as usize > MAX_COLUMNS {
            let table = named(table);
            let why = format!("A scan of '{table}' names more than {MAX_COLUMNS} columns");
            return Err(config(why));
        }
        array
            .iter()
            .map(|name| self.name(&name, &|| column_of(table)))
            .collect()
    }

    /// The configuration of the `options` of an `open`, and the mode of its page.
    fn options(&mut self, options: &JsValue) -> Result<(DispatchConfig, Int64), ClientError> {
        if !plain(options) {
            return Err(config("The options are not an object".to_string()));
        }
        let text =
            |reader: &mut Self, name: &str| reader.name(&needed(options, name)?, &|| name.into());
        let (server, person) = (text(self, "server")?, text(self, "person")?);
        let directory = text(self, "directory")?;
        let mut dispatch = DispatchConfig::new(&person, &server, &directory);
        let client = &mut dispatch.client;
        let durations = [
            ("writeTimeout", &mut client.write_timeout),
            ("backoffBase", &mut client.backoff_base),
            ("backoffMax", &mut client.backoff_max),
            ("heartbeatInterval", &mut client.heartbeat_interval),
            ("retryBase", &mut client.retry_base),
            ("retryMax", &mut client.retry_max),
            ("eventsRetry", &mut client.events_retry),
            ("idleTimeout", &mut dispatch.idle_timeout),
        ];
        for (name, duration) in durations {
            if let Some(ms) = field(options, name) {
                *duration = Duration::from_millis(number(&ms, name)?);
            }
        }
        if let Some(bytes) = field(options, "maxSnapshotBytes") {
            dispatch.client.max_snapshot_bytes = number(&bytes, "maxSnapshotBytes")?;
        }
        if let Some(streams) = field(options, "maxStreams") {
            let streams = number(&streams, "maxStreams")?;
            let not = || config("The maxStreams is past u32::MAX".to_string());
            dispatch.max_streams = u32::try_from(streams).map_err(|_| not())?;
        }
        dispatch.share = flag(options, "share")?.unwrap_or(dispatch.share);
        dispatch.client.precheck = flag(options, "precheck")?.unwrap_or(dispatch.client.precheck);
        if let Some(mode) = field(options, "freshness") {
            dispatch.client.freshness = freshness(&mode)?;
        }
        let int64 = match field(options, "int64").map(|mode| word(&mode)) {
            None => Int64::Number,
            Some(Some(mode)) if mode == "number" => Int64::Number,
            Some(Some(mode)) if mode == "bigint" => Int64::BigInt,
            Some(_) => return Err(config("The int64 is not 'number' or 'bigint'".into())),
        };
        Ok((dispatch, int64))
    }
}

/// Whether `value` is a plain object, as a row, a key, a scan or the options are: of the
/// prototype of the objects, or of none. An array, a `Date` or a `Map` is not.
fn plain(value: &JsValue) -> bool {
    if !value.is_object() {
        return false;
    }
    let prototype = Object::get_prototype_of(value);
    prototype.is_null() || prototype == Object::get_prototype_of(&Object::new())
}

/// What names a column of the table `table` (the string of its name), for an error.
fn column_of(table: &JsValue) -> String {
    format!("name of a column of the table '{}'", named(table))
}

/// The text of `name`, the string of a name that the reader measured and checked: for an error.
fn named(name: &JsValue) -> String {
    name.as_string().unwrap_or_default()
}

/// `value`, a `number` that is a safe integer, not negative (`what`): `Config` if it is not.
fn number(value: &JsValue, what: &str) -> Result<u64, ClientError> {
    let number = value.as_f64().and_then(|number| whole(number, MAX_SAFE));
    let not = || config(format!("The {what} is not a safe integer, not negative"));
    Ok(number.ok_or_else(not)? as u64)
}

/// `name` of `object`, a boolean, if it has it: `Config` if it is not one.
fn flag(object: &JsValue, name: &str) -> Result<Option<bool>, ClientError> {
    let Some(value) = field(object, name) else {
        return Ok(None);
    };
    let not = || config(format!("The {name} is not a boolean"));
    value.as_bool().ok_or_else(not).map(Some)
}

/// The mode of `value`: `Config` if it is none.
fn freshness(value: &JsValue) -> Result<Freshness, ClientError> {
    match word(value).as_deref() {
        Some("live") => Ok(Freshness::Live),
        Some("periodic") => Ok(Freshness::Periodic),
        Some("manual") => Ok(Freshness::Manual),
        _ => Err(config(
            "The freshness is not 'live', 'periodic' or 'manual'".into(),
        )),
    }
}

/// `value` as a word of the codec, the name of a command or of a mode: a string of at most 16
/// UTF-16 units, as short as the head of a command of the binary codec. Of one with a lone
/// surrogate, a word that names nothing.
fn word(value: &JsValue) -> Option<String> {
    let string = value.dyn_ref::<JsString>().filter(|_| value.is_string())?;
    (string.length() <= 16).then(|| String::from(string))
}

#[cfg(test)]
#[path = "tests/objects.rs"]
mod tests;
