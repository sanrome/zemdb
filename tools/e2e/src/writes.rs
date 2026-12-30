//! What a client wrote, and how each write ended, in a file that outlives the client.

use crate::Result;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fs::File;
use std::io::Write as _;
use std::path::Path;
use zemdb_client::{ClientError, Key, Row};

/// The column that every table of a scenario has, with the mark of the last write of the row: so
/// the write is found in the log. A delete does not have it, and is found by its key.
pub const MARK: &str = "write";

/// What a write asks for, as the facade takes it.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum Change {
    Insert { row: Row },
    Update { key: Key, changes: Row },
    Delete { key: Key },
}

/// A write of a client. An insert or an update has `mark` in the column [`MARK`].
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Write {
    /// Its own: no other write of the room has it, of any client.
    pub mark: String,
    /// The person of its client, who owns the rows that it writes.
    pub owner: String,
    pub table: String,
    pub change: Change,
}

/// A write and its end: none, if its client died before.
#[derive(Clone, Debug, PartialEq)]
pub struct Written {
    pub write: Write,
    pub end: Option<Result<(), ClientError>>,
}

/// The file where a client writes down each write before it makes it, and its end once it has it.
/// What it wrote stays if the process is killed.
#[derive(Debug)]
pub struct Registry(File);

/// A line of the file, in JSON.
#[derive(Serialize, Deserialize)]
enum Line<W, E> {
    Starts(W),
    Ends { mark: String, end: E },
}

impl Registry {
    /// A new file, of this run of the client.
    pub fn create(path: &Path) -> Result<Self> {
        let mut file = File::options();
        Ok(Self(file.append(true).create_new(true).open(path)?))
    }

    /// Before `write` is made.
    pub fn starts(&self, write: &Write) -> Result<()> {
        self.line(&Line::<_, ()>::Starts(write))
    }

    /// Once the write `mark` ended.
    pub fn ends(&self, mark: &str, end: &Result<(), ClientError>) -> Result<()> {
        let mark = mark.to_string();
        self.line(&Line::<(), _>::Ends { mark, end })
    }

    /// In a single call to the system, so that the writes at once do not mix their lines.
    fn line(&self, line: &impl Serialize) -> Result<()> {
        let line = serde_json::to_string(line)? + "\n";
        Ok((&self.0).write_all(line.as_bytes())?)
    }
}

/// The writes of the file of a [`Registry`], in the order in which they started. A last line cut
/// short, by the death of the client, does not count.
pub fn read_writes(path: &Path) -> Result<Vec<Written>> {
    let bytes = std::fs::read(path)?;
    // It may be cut within a character.
    let end = bytes.iter().rposition(|byte| *byte == b'\n').unwrap_or(0);
    let whole = std::str::from_utf8(&bytes[..end])?;
    let mut writes: Vec<Written> = Vec::new();
    let mut known = HashMap::new();
    for line in whole.lines() {
        let line = serde_json::from_str(line).map_err(|err| format!("{err}: {line}"))?;
        let mark = match &line {
            Line::Starts(Write { mark, .. }) | Line::Ends { mark, .. } => mark,
        };
        let at = known.get(mark).copied();
        match (line, at.and_then(|at: usize| writes.get_mut(at))) {
            (Line::Starts(write), None) => {
                known.insert(write.mark.clone(), writes.len());
                writes.push(Written { write, end: None });
            }
            (Line::Ends { end, .. }, Some(known)) if known.end.is_none() => known.end = Some(end),
            (Line::Starts(Write { mark, .. }) | Line::Ends { mark, .. }, _) => {
                return Err(format!("{mark} starts twice, or ends without a start").into())
            }
        }
    }
    Ok(writes)
}
