//! What has to hold at the end of a scenario, whatever happened to the network and to the
//! processes: each write is in the log as its end says, and every replica has the rows that the
//! log gives.

use crate::oracle::{Oracle, Reason};
use crate::writes::{Change, Write, Written, MARK};
use crate::Result;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};
use zemdb_client::{ClientError, Key, Row, Violation};
use zemdb_core::{
    ColumnUpdate, CompactRow, Operation, OperationKind, PrimaryKey, Schema, SequencedOperation,
    TableSchema, Value,
};

/// The rows of every table by its name, in the order of their keys.
pub type Tables = BTreeMap<String, Vec<Row>>;

/// A replica at the end of the scenario.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Replica {
    pub name: String,
    /// The sequence of the last operation that it applied.
    pub head: u64,
    pub tables: Tables,
}

/// Checks the writes of every client and the replicas against `log`, the whole log of a room of
/// `schema`, and says all that does not hold, in a line each. It ends there with a log that has a
/// hole or an operation that is not valid, which the model does not take, and with writes that
/// could not be found in the log. What holds:
///
/// - each operation of the log is what one of the writes asked for, of its owner;
/// - a write that the replica decided is in the log once, and the model decides the same on it;
/// - one of unknown end, or whose client died, is there at most once;
/// - one that ended in any other way had no effect, and is not there;
/// - every replica is at the end of the log, with the rows of the model.
pub fn verify(
    schema: &Schema,
    log: &[SequencedOperation],
    writes: &[Written],
    replicas: &[Replica],
) -> Result<()> {
    let mut problems = Vec::new();
    let mut writes = Writes::new(schema, writes)?;
    let mut model = Oracle::new(schema.clone());
    for (seq, op) in (1..).zip(log) {
        if op.seq.get() != seq {
            return Err(format!("The log has {} where {seq} goes", op.seq.get()).into());
        }
        if let Err(err) = schema.validate_operation(&op.op) {
            problems.push(format!("The operation {seq} is not valid: {err}"));
            return Err(problems.join("\n").into());
        }
        let rejected = model.apply_batch(std::slice::from_ref(op)).pop();
        let decision = decision(rejected.map(|(_, reason)| reason));
        let Some(found) = writes.of(schema, &op.op) else {
            problems.push(format!("The operation {seq} is of no write: {op:?}"));
            continue;
        };
        found.decisions.push(decision);
        let write = &found.written.write;
        if !asks_for(schema, write, &op.op) {
            problems.push(format!(
                "The operation {seq} is not what {write:?} asks for"
            ));
        }
    }
    problems.extend(writes.by_mark.values().filter_map(Found::problem));
    let head = log.len() as u64;
    for replica in replicas {
        let name = &replica.name;
        if replica.head != head {
            let at = replica.head;
            problems.push(format!("{name} is at {at}, and the log at {head}"));
            continue;
        }
        let unknown = |table: &&String| schema.get_table_by_name(table).is_none();
        if let Some(table) = replica.tables.keys().find(unknown) {
            problems.push(format!(
                "{name} has a table {table}, which is not of the schema"
            ));
        }
        for table in schema.tables() {
            let given = rows(table, &model);
            let has = replica.tables.get(table.name()).into_iter().flatten();
            let has: Vec<_> = has.map(without_nulls).collect();
            if has != given {
                let table = table.name();
                let at = has.iter().zip(&given).take_while(|(a, b)| a == b).count();
                let (has, given) = (has.get(at), given.get(at));
                problems.push(format!(
                    "{name} has other rows in {table}: {has:?}, where the log gives {given:?}"
                ));
            }
        }
    }
    match problems.is_empty() {
        true => Ok(()),
        false => Err(problems.join("\n").into()),
    }
}

/// The writes of a scenario, as the log names them.
struct Writes<'a> {
    by_mark: BTreeMap<&'a str, Found<'a>>,
    /// The marks of the deletes that may have been sent, by their table and key.
    deletes: HashMap<(u16, PrimaryKey), &'a str>,
}

/// A write, and what the model decided on it each time that the log has it.
struct Found<'a> {
    written: &'a Written,
    decisions: Vec<Result<(), ClientError>>,
}

impl<'a> Writes<'a> {
    /// An error, if the scenario has some that could not be told apart in the log.
    fn new(schema: &Schema, writes: &'a [Written]) -> Result<Self> {
        let (mut by_mark, mut deletes) = (BTreeMap::new(), HashMap::new());
        for written in writes {
            let Write {
                mark,
                table,
                change,
                ..
            } = &written.write;
            let decisions = Vec::new();
            let found = Found { written, decisions };
            if by_mark.insert(mark.as_str(), found).is_some() {
                return Err(format!("{mark} is of two writes").into());
            }
            let marked = match change {
                Change::Insert { row: values }
                | Change::Update {
                    changes: values, ..
                } => values.get(MARK) == Some(&Value::from(mark.as_str())),
                Change::Delete { key } => {
                    let table = schema.get_table_by_name(table);
                    let key = table.and_then(|table| Some((table.table_id(), pk(table, key)?)));
                    let whole = key.is_some();
                    let sent = key.filter(|_| !sent_nothing(written));
                    let other = sent.and_then(|key| deletes.insert(key, mark.as_str()));
                    if let Some(other) = other {
                        return Err(format!("{other} and {mark} delete the same key").into());
                    }
                    whole
                }
            };
            if !marked {
                return Err(format!("{mark} does not have its mark, or its whole key").into());
            }
        }
        Ok(Self { by_mark, deletes })
    }

    /// The write of `op`, by its mark, or by the key of a delete.
    fn of(&mut self, schema: &Schema, op: &Operation) -> Option<&mut Found<'a>> {
        let column = schema.get_table_by_id(op.table_id())?.column_index(MARK)?;
        let mark = match op.kind() {
            OperationKind::Insert { row } => row.get(column),
            OperationKind::Update { updates } => value_of(updates, column),
            OperationKind::Delete { .. } => {
                let mark = self.deletes.get(&(op.table_id(), op.pk().clone()))?;
                return self.by_mark.get_mut(mark);
            }
        };
        match mark? {
            Value::String(mark) => self.by_mark.get_mut(&**mark),
            _ => None,
        }
    }
}

impl Found<'_> {
    /// How the end of the write does not agree with the log, if it does not.
    fn problem(&self) -> Option<String> {
        let decisions = &self.decisions;
        let agrees = match &self.written.end {
            _ if sent_nothing(self.written) => decisions.is_empty(),
            None | Some(Err(ClientError::OutcomeUnknown)) => decisions.len() <= 1,
            Some(end) => std::slice::from_ref(end) == decisions.as_slice(),
        };
        let mark = &self.written.write.mark;
        let end = match &self.written.end {
            Some(end) => format!("{end:?}"),
            None => "the death of its client".to_string(),
        };
        let times = decisions.len();
        let problem = || {
            format!("{mark} ended with {end} and is in the log {times} times, with {decisions:?}")
        };
        (!agrees).then(problem)
    }
}

/// Whether `written` had no effect, for its client: with an error that is neither a decision of the
/// replica nor an unknown outcome.
fn sent_nothing(written: &Written) -> bool {
    use ClientError::{ConstraintViolation, OutcomeUnknown, RowMissing};
    match &written.end {
        None | Some(Ok(())) => false,
        Some(Err(err)) => !matches!(err, ConstraintViolation(_) | OutcomeUnknown | RowMissing),
    }
}

/// Whether `op` is what `write` asks for: its table, its key and its values, and no other value
/// but its owner, which the client fills.
fn asks_for(schema: &Schema, write: &Write, op: &Operation) -> bool {
    let table = schema.get_table_by_id(op.table_id());
    let Some(table) = table.filter(|table| table.name() == write.table) else {
        return false;
    };
    let owner = Value::from(write.owner.as_str());
    if table.owner().is_some() && table.declared_owner(op) != Some(&owner) {
        return false;
    }
    let same = |asked: &Row, value: &dyn Fn(usize) -> Option<Value>| {
        (0..).zip(table.columns()).all(|(i, column)| {
            let owner = table.owner_column_index() == Some(i);
            owner || asked.get(column.name()).cloned() == value(i)
        })
    };
    match (&write.change, op.kind()) {
        (Change::Insert { row: asked }, OperationKind::Insert { row }) => {
            // A column left out is a null.
            same(&without_nulls(asked), &|i| {
                row.get(i).filter(|value| !value.is_null()).cloned()
            })
        }
        (Change::Update { key, changes }, OperationKind::Update { updates }) => {
            pk(table, key).as_ref() == Some(op.pk())
                && same(changes, &|i| value_of(updates, i).cloned())
        }
        (Change::Delete { .. }, OperationKind::Delete { .. }) => true,
        _ => false,
    }
}

/// The change of the column at `column`, if it has one.
fn value_of(updates: &[ColumnUpdate], column: usize) -> Option<&Value> {
    let update = (updates.iter()).find(|update| usize::from(update.column_idx()) == column);
    update.map(ColumnUpdate::value)
}

/// `key` as the log has it, if it has every column of the key of `table`.
fn pk(table: &TableSchema, key: &Key) -> Option<PrimaryKey> {
    let values = table.primary_key().iter().map(|name| key.get(name));
    let values: Option<Vec<_>> = values.map(Option::<&Value>::cloned).collect();
    Some(PrimaryKey::composite(values?))
}

/// The rows of `table` in the model, by the names of their columns, without their nulls.
fn rows(table: &TableSchema, model: &Oracle) -> Vec<Row> {
    let rows = model.rows().get(&table.table_id());
    let named = |row: &CompactRow| {
        let mut named = Row::new();
        for (column, value) in table.columns().iter().zip(row.iter()) {
            named.set(column.name(), value.clone());
        }
        without_nulls(&named)
    };
    rows.into_iter()
        .flatten()
        .map(|(_, row)| named(row))
        .collect()
}

/// A null and a column that a short row does not have are the same.
fn without_nulls(row: &Row) -> Row {
    let mut bare = Row::new();
    for (name, value) in row.iter().filter(|(_, value)| !value.is_null()) {
        bare.set(name.clone(), value.clone());
    }
    bare
}

/// The end of a write that the model applies, or rejects for `reason`.
fn decision(reason: Option<Reason>) -> Result<(), ClientError> {
    let violation = match reason {
        None => return Ok(()),
        Some(Reason::MissingRow) => return Err(ClientError::RowMissing),
        Some(Reason::Duplicate) => Violation::Duplicate,
        Some(Reason::NotOwner) => Violation::NotOwner,
        Some(Reason::Unique(constraint)) => Violation::Unique { constraint },
        Some(Reason::ForeignKey(constraint)) => Violation::ForeignKey { constraint },
        Some(Reason::Restrict(constraint)) => Violation::Restrict { constraint },
    };
    Err(ClientError::ConstraintViolation(violation))
}
