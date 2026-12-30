//! What verifies a scenario, against logs and registries made up: one that is right passes, and
//! each way in which it can be wrong is found, and named.

use std::io::Write as _;
use zemdb_client::{ClientError, Key, Row, Violation};
use zemdb_core::{
    ColumnUpdate, CompactRow, Operation, PrimaryKey, RoomId, SequencedOperation, Value,
};
use zemdb_e2e::{
    board, read_writes, verify, Change, Registry, Replica, Tables, Write, Written, MARK,
};

type End = Option<Result<(), ClientError>>;

fn text(text: &str) -> Value {
    Value::from(text)
}

fn int(n: i64) -> Value {
    Value::from(n)
}

fn written(mark: &str, table: &str, change: Change, end: End) -> Written {
    let (mark, table) = (mark.to_string(), table.to_string());
    // The clients of the scenario are `a`, `b` and `c`.
    let owner = mark[..1].to_string();
    let write = Write {
        mark,
        owner,
        table,
        change,
    };
    Written { write, end }
}

fn id(id: i64) -> Key {
    Key::new().with("id", id)
}

/// The insert of a team, as the client writes it.
fn team(mark: &str, id: i64, name: &str, end: End) -> Written {
    let row = Row::new().with("id", id).with("name", name);
    let row = row.with(MARK, mark);
    written(mark, "teams", Change::Insert { row }, end)
}

/// The same, as the log has it.
fn team_op(mark: &str, id: i64, name: &str) -> Operation {
    let row = CompactRow::new(vec![int(id), text(name), text(mark)]);
    Operation::insert(0, PrimaryKey::single(id), row, 7)
}

fn sequenced(ops: Vec<Operation>) -> Vec<SequencedOperation> {
    let seqs = 1_u64..;
    let ops = seqs.zip(ops);
    ops.map(|(seq, op)| SequencedOperation::new(seq, op))
        .collect()
}

fn violation(violation: Violation) -> End {
    Some(Err(ClientError::ConstraintViolation(violation)))
}

fn unique() -> End {
    let constraint = "teams_name".to_string();
    violation(Violation::Unique { constraint })
}

fn offline() -> End {
    Some(Err(ClientError::Offline(RoomId::new("room").unwrap())))
}

/// The end of a scenario.
struct Scenario {
    log: Vec<Operation>,
    writes: Vec<Written>,
    replicas: Vec<Replica>,
}

impl Scenario {
    /// One that is right, with an end of each kind: `a` creates two teams, one deleted later, `b`
    /// renames the other, and joins it and votes; a repeated name and a second vote are rejected;
    /// and of the writes of unknown end, one arrived and one did not, as with those of a client
    /// that died.
    fn right() -> Self {
        let rename = Row::new().with("name", "Reds").with(MARK, "b1");
        let player = Row::new().with("id", 1).with(MARK, "b2");
        let vote = |mark: &str| {
            let row = Row::new().with("round", 1).with("team", 1);
            let row = row.with(MARK, mark);
            Change::Insert { row }
        };
        let vote_op = |mark: &str| {
            let row = CompactRow::new(vec![text("b"), int(1), int(1), text(mark)]);
            let pk = PrimaryKey::composite([text("b"), int(1)]);
            Operation::insert(2, pk, row, 7)
        };
        let unknown = Some(Err(ClientError::OutcomeUnknown));
        let writes = vec![
            team("a1", 1, "One", Some(Ok(()))),
            team("a2", 2, "Two", Some(Ok(()))),
            written(
                "b1",
                "teams",
                Change::Update {
                    key: id(1),
                    changes: rename,
                },
                Some(Ok(())),
            ),
            team("a3", 3, "Reds", unique()),
            written(
                "b2",
                "players",
                Change::Insert { row: player },
                Some(Ok(())),
            ),
            written("b3", "votes", vote("b3"), Some(Ok(()))),
            written("b4", "votes", vote("b4"), violation(Violation::Duplicate)),
            written("a4", "teams", Change::Delete { key: id(2) }, Some(Ok(()))),
            team("a5", 5, "Five", unknown.clone()),
            team("a6", 6, "Six", unknown),
            team("b5", 7, "Seven", None),
            team("b6", 8, "Eight", None),
            team("a7", 9, "Nine", offline()),
        ];
        let renamed = vec![
            ColumnUpdate::new(1, text("Reds")),
            ColumnUpdate::new(2, text("b1")),
        ];
        let player = CompactRow::new(vec![int(1), text("b"), Value::Null, text("b2")]);
        let log = vec![
            team_op("a1", 1, "One"),
            team_op("a2", 2, "Two"),
            Operation::update(0, PrimaryKey::single(1), renamed, 7),
            team_op("a3", 3, "Reds"),
            Operation::insert(1, PrimaryKey::single(1), player, 7),
            vote_op("b3"),
            vote_op("b4"),
            Operation::delete(0, PrimaryKey::single(2), 7),
            team_op("a5", 5, "Five"),
            team_op("b5", 7, "Seven"),
        ];
        let team = |id: i64, name: &str, mark: &str| {
            let row = Row::new().with("id", id).with("name", name);
            row.with(MARK, mark)
        };
        let teams = vec![
            team(1, "Reds", "b1"),
            team(5, "Five", "a5"),
            team(7, "Seven", "b5"),
        ];
        let player = Row::new().with("id", 1).with("owner", "b");
        let player = player.with("team", Value::Null).with(MARK, "b2");
        let vote = Row::new().with("voter", "b").with("round", 1);
        let vote = vote.with("team", 1).with(MARK, "b3");
        let tables = [
            ("teams", teams),
            ("players", vec![player]),
            ("votes", vec![vote]),
        ];
        let tables = tables.map(|(name, rows)| (name.to_string(), rows));
        let replica = |name: &str| Replica {
            name: name.to_string(),
            head: 10,
            tables: Tables::from(tables.clone()),
        };
        let replicas = vec![replica("a"), replica("b")];
        Self {
            log,
            writes,
            replicas,
        }
    }

    fn write(&mut self, mark: &str) -> &mut Written {
        let write = self.writes.iter_mut().find(|w| w.write.mark == mark);
        write.unwrap()
    }

    /// Without the operation of `seq`, and the replicas as if it had never been.
    fn lose(&mut self, seq: usize) {
        self.log.remove(seq - 1);
        for replica in &mut self.replicas {
            replica.head -= 1;
        }
    }

    /// With `op` at the end of the log, which the replicas did apply, without an effect.
    fn add(&mut self, op: Operation) {
        self.log.push(op);
        for replica in &mut self.replicas {
            replica.head += 1;
        }
    }

    /// What the verification says, that has to fail with each of `parts` in its error, and with
    /// nothing else.
    fn fails(self, parts: &[&str]) {
        let log = sequenced(self.log);
        let verified = verify(&board(), &log, &self.writes, &self.replicas);
        let err = verified.expect_err("it passed").to_string();
        assert_eq!(err.lines().count(), parts.len(), "{err}");
        for part in parts {
            assert!(err.contains(part), "{part}: {err}");
        }
    }
}

#[test]
fn a_scenario_that_is_right_passes() {
    let right = Scenario::right();
    let log = sequenced(right.log);
    verify(&board(), &log, &right.writes, &right.replicas).unwrap();
}

#[test]
fn a_write_taken_that_the_log_lacks_is_found() {
    let mut scenario = Scenario::right();
    scenario.write("a6").end = Some(Ok(()));
    scenario.fails(&["a6 ended with Ok(()) and is in the log 0 times"]);
    // Also a delete, which has no mark.
    let mut scenario = Scenario::right();
    let delete = Change::Delete { key: id(99) };
    let delete = written("a9", "teams", delete, Some(Ok(())));
    scenario.writes.push(delete);
    scenario.fails(&["a9 ended with Ok(()) and is in the log 0 times"]);
}

#[test]
fn a_write_sequenced_twice_is_found_however_it_ended() {
    // Repeated, an insert of a row that did not change since has no effect of its own.
    for (mark, op) in [
        ("a5", team_op("a5", 5, "Five")),
        ("b5", team_op("b5", 7, "Seven")),
    ] {
        let mut scenario = Scenario::right();
        scenario.add(op.clone());
        scenario.fails(&[&format!("{mark} ended with")]);
        let mut scenario = Scenario::right();
        scenario.write(mark).end = Some(Ok(()));
        scenario.add(op);
        scenario.fails(&[&format!(
            "{mark} ended with Ok(()) and is in the log 2 times"
        )]);
    }
    let mut scenario = Scenario::right();
    scenario.add(Operation::delete(0, PrimaryKey::single(2), 7));
    scenario.fails(&["a4 ended with Ok(()) and is in the log 2 times"]);
}

#[test]
fn a_write_rejected_that_had_an_effect_is_found() {
    let mut scenario = Scenario::right();
    scenario.write("a5").end = unique();
    scenario.fails(&["a5 ended with"]);
    // In the replicas, too: its end is right.
    let mut scenario = Scenario::right();
    let row = Row::new().with("id", 3).with("name", "Reds");
    let row = row.with(MARK, "a3");
    for replica in &mut scenario.replicas {
        replica
            .tables
            .get_mut("teams")
            .unwrap()
            .insert(1, row.clone());
    }
    scenario.fails(&["a has other rows in teams", "b has other rows in teams"]);
}

#[test]
fn a_write_rejected_that_the_log_lacks_or_for_another_reason_is_found() {
    let mut scenario = Scenario::right();
    scenario.lose(4);
    scenario.fails(&["a3 ended with"]);
    let mut scenario = Scenario::right();
    scenario.write("a3").end = Some(Err(ClientError::RowMissing));
    scenario.fails(&["a3 ended with"]);
    let mut scenario = Scenario::right();
    scenario.write("a3").end = Some(Ok(()));
    scenario.fails(&["a3 ended with"]);
}

#[test]
fn each_reason_of_a_rejection_is_that_of_the_end_of_the_write() {
    let foreign_key = |name: &str| {
        let constraint = name.to_string();
        violation(Violation::ForeignKey { constraint })
    };
    let restrict = violation(Violation::Restrict {
        constraint: "votes_team".to_string(),
    });
    let missing = Some(Err(ClientError::RowMissing));
    let not_owner = violation(Violation::NotOwner);
    let mark = |column| ColumnUpdate::new(column, text("c1"));
    let update = |id: i64| Change::Update {
        key: Key::new().with("id", id),
        changes: Row::new().with(MARK, "c1"),
    };
    let player = Row::new().with("id", 9).with("team", 99);
    let player = player.with(MARK, "c1");
    let player_op = CompactRow::new(vec![int(9), text("c"), int(99), text("c1")]);
    let owned = vec![ColumnUpdate::new(1, text("c")), mark(3)];
    let cases = [
        (
            written("c1", "teams", update(50), missing),
            Operation::update(0, PrimaryKey::single(50), vec![mark(2)], 7),
        ),
        (
            written(
                "c1",
                "players",
                Change::Insert { row: player },
                foreign_key("players_team"),
            ),
            Operation::insert(1, PrimaryKey::single(9), player_op, 7),
        ),
        (
            written("c1", "teams", Change::Delete { key: id(1) }, restrict),
            Operation::delete(0, PrimaryKey::single(1), 7),
        ),
        (
            written("c1", "players", update(1), not_owner),
            Operation::update(1, PrimaryKey::single(1), owned, 7),
        ),
    ];
    for (write, op) in cases {
        let mut scenario = Scenario::right();
        scenario.writes.push(write.clone());
        scenario.add(op);
        let log = sequenced(scenario.log.clone());
        let verified = verify(&board(), &log, &scenario.writes, &scenario.replicas);
        verified.unwrap_or_else(|err| panic!("{write:?}: {err}"));
        scenario.write("c1").end = Some(Ok(()));
        scenario.fails(&["c1 ended with Ok(()) and is in the log 1 times"]);
    }
}

#[test]
fn a_write_that_sent_nothing_and_is_in_the_log_is_found() {
    let ends = [
        ClientError::Offline(RoomId::new("room").unwrap()),
        ClientError::PrecheckFailed(zemdb_client::Rejection::RowMissing),
        ClientError::Network("no reply to the registration".to_string()),
    ];
    for end in ends {
        let mut scenario = Scenario::right();
        scenario.write("a5").end = Some(Err(end));
        scenario.fails(&["a5 ended with"]);
    }
}

#[test]
fn an_operation_that_no_client_wrote_is_found() {
    let mut scenario = Scenario::right();
    scenario.add(team_op("x1", 5, "Five"));
    scenario.replicas.clear();
    scenario.fails(&["11 is of no write"]);
    let mut scenario = Scenario::right();
    scenario.add(Operation::delete(0, PrimaryKey::single(50), 7));
    scenario.fails(&["11 is of no write"]);
}

#[test]
fn an_operation_that_is_not_what_its_write_asked_for_is_found() {
    // Another value, another key, a column less, another kind and the key of an update.
    let renamed = |updates| Operation::update(0, PrimaryKey::single(1), updates, 7);
    let mark = ColumnUpdate::new(2, text("b1"));
    let others = [
        (1, team_op("a1", 1, "Uno")),
        (1, team_op("a1", 4, "One")),
        (3, renamed(vec![mark.clone()])),
        (3, team_op("b1", 1, "Reds")),
        (
            3,
            Operation::update(
                0,
                PrimaryKey::single(2),
                vec![ColumnUpdate::new(1, text("Reds")), mark],
                7,
            ),
        ),
    ];
    for (seq, op) in others {
        let mut scenario = Scenario::right();
        // The rows follow from the log, whatever it has.
        scenario.replicas.clear();
        scenario.log[seq - 1] = op;
        let log = sequenced(scenario.log);
        let verified = verify(&board(), &log, &scenario.writes, &[]);
        let err = verified.expect_err("it passed").to_string();
        assert!(err.contains(&format!("{seq} is not what")), "{err}");
    }
    let mut scenario = Scenario::right();
    scenario.write("a1").write.table = "players".to_string();
    scenario.fails(&["1 is not what"]);
    // Of another owner than its client.
    let mut scenario = Scenario::right();
    let row = CompactRow::new(vec![int(1), text("c"), Value::Null, text("b2")]);
    scenario.log[4] = Operation::insert(1, PrimaryKey::single(1), row, 7);
    scenario.replicas.clear();
    scenario.fails(&["5 is not what"]);
    // A column that the write left out.
    let mut scenario = Scenario::right();
    let row = CompactRow::new(vec![int(1), text("b"), int(1), text("b2")]);
    scenario.log[4] = Operation::insert(1, PrimaryKey::single(1), row, 7);
    scenario.replicas.clear();
    scenario.fails(&["5 is not what"]);
}

#[test]
fn two_replicas_that_differ_are_found() {
    // A row that is not there, one of another value, and one too many.
    let mut scenario = Scenario::right();
    scenario.replicas[1].tables.get_mut("teams").unwrap().pop();
    scenario.fails(&["b has other rows in teams"]);
    let mut scenario = Scenario::right();
    let votes = scenario.replicas[0].tables.get_mut("votes").unwrap();
    votes[0].set("team", 5);
    scenario.fails(&["a has other rows in votes"]);
    let mut scenario = Scenario::right();
    let votes = scenario.replicas[0].tables.get_mut("votes").unwrap();
    votes.push(votes[0].clone());
    scenario.fails(&["a has other rows in votes"]);
    // A table that the schema does not have.
    let mut scenario = Scenario::right();
    let tables = &mut scenario.replicas[1].tables;
    tables.insert("ghosts".to_string(), Vec::new());
    scenario.fails(&["b has a table ghosts"]);
    // Without the table.
    let mut scenario = Scenario::right();
    scenario.replicas[0].tables.remove("players");
    scenario.fails(&["a has other rows in players"]);
}

#[test]
fn a_replica_that_is_not_at_the_end_of_the_log_is_found_with_the_same_rows() {
    let mut scenario = Scenario::right();
    scenario
        .log
        .push(Operation::delete(0, PrimaryKey::single(77), 7));
    let delete = Change::Delete { key: id(77) };
    let delete = written("a9", "teams", delete, Some(Ok(())));
    scenario.writes.push(delete);
    scenario.replicas[0].head = 11;
    scenario.fails(&["b is at 10, and the log at 11"]);
    // Ahead, the log is not whole.
    let mut scenario = Scenario::right();
    scenario.replicas[1].head = 11;
    scenario.fails(&["b is at 11, and the log at 10"]);
}

#[test]
fn an_operation_that_is_not_of_the_schema_ends_the_verification() {
    let mut scenario = Scenario::right();
    scenario.log[0] = team_op("x1", 1, "One");
    let row = CompactRow::new(vec![int(1)]);
    scenario.log[2] = Operation::insert(9, PrimaryKey::single(1), row, 7);
    // With what it found before.
    scenario.fails(&["1 is of no write", "The operation 3 is not valid"]);
}

#[test]
fn a_null_that_a_write_asks_for_is_a_column_left_out() {
    let mut scenario = Scenario::right();
    let row = Row::new().with("id", 1).with("team", Value::Null);
    let row = row.with(MARK, "b2");
    scenario.write("b2").write.change = Change::Insert { row };
    let log = sequenced(scenario.log);
    verify(&board(), &log, &scenario.writes, &scenario.replicas).unwrap();
}

#[test]
fn deletes_of_a_key_are_told_apart_if_only_one_was_sent() {
    // Of another table, and again once the network is back.
    let mut scenario = Scenario::right();
    let delete = |mark: &str, table: &str, end| {
        let change = Change::Delete { key: id(2) };
        written(mark, table, change, end)
    };
    scenario.writes.insert(0, delete("a8", "teams", offline()));
    scenario.writes.push(delete("a9", "teams", offline()));
    scenario.writes.push(delete("b9", "players", Some(Ok(()))));
    let owner = Value::from("b");
    scenario.add(Operation::delete_with_owner(
        1,
        PrimaryKey::single(2),
        owner,
        7,
    ));
    let log = sequenced(scenario.log.clone());
    verify(&board(), &log, &scenario.writes, &scenario.replicas).unwrap();
    // One that sent nothing does not explain an operation.
    scenario.writes.retain(|written| written.write.mark != "a4");
    scenario.fails(&["The operation 8 is of no write"]);
}

#[test]
fn a_log_with_a_hole_is_not_verified() {
    let right = Scenario::right();
    let mut log = sequenced(right.log);
    log.remove(4);
    let err = verify(&board(), &log, &right.writes, &[]).unwrap_err();
    assert!(err.to_string().contains("5"), "{err}");
}

#[test]
fn writes_that_cannot_be_told_apart_are_an_error_of_the_scenario() {
    let mut scenario = Scenario::right();
    scenario.writes.push(team("a1", 1, "One", None));
    scenario.fails(&["a1 is of two writes"]);
    let mut scenario = Scenario::right();
    let again = Change::Delete { key: id(2) };
    scenario.writes.push(written("a9", "teams", again, None));
    scenario.fails(&["a4 and a9 delete the same key"]);
    let mut scenario = Scenario::right();
    let keyless = Change::Delete { key: Key::new() };
    scenario.writes.push(written("a9", "teams", keyless, None));
    scenario.fails(&["a9 does not have its mark, or its whole key"]);
    // A write without its mark would never be found.
    let mut scenario = Scenario::right();
    let mut unmarked = team("a9", 9, "Nine", None);
    unmarked.write.mark = "a10".to_string();
    scenario.writes.push(unmarked);
    scenario.fails(&["a10 does not have its mark"]);
}

// ---------------------------------------------------------------------------------------------
// The registry

#[test]
fn a_registry_gives_back_each_write_with_its_end() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("writes");
    let registry = Registry::create(&path).unwrap();
    let mut writes = Scenario::right().writes;
    // Two at a time: the second ends before the first.
    for pair in writes.chunks(2) {
        for written in pair {
            registry.starts(&written.write).unwrap();
        }
        for written in pair.iter().rev() {
            if let Some(end) = &written.end {
                registry.ends(&written.write.mark, end).unwrap();
            }
        }
    }
    assert_eq!(read_writes(&path).unwrap(), writes);
    // Dead while it wrote the last line, the write had not ended.
    let whole = std::fs::read(&path).unwrap();
    std::fs::write(&path, &whole[..whole.len() - 1]).unwrap();
    writes.last_mut().unwrap().end = None;
    assert_eq!(read_writes(&path).unwrap(), writes);
}

#[test]
fn a_registry_cut_at_any_byte_gives_the_lines_before() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("writes");
    let registry = Registry::create(&path).unwrap();
    // A cut may fall within a character.
    let writes = [team("a1", 1, "Ñandú", None), team("a2", 2, "Peña", None)];
    registry.starts(&writes[0].write).unwrap();
    let first = std::fs::metadata(&path).unwrap().len() as usize;
    registry.starts(&writes[1].write).unwrap();
    let whole = std::fs::read(&path).unwrap();
    for cut in 0..=whole.len() {
        std::fs::write(&path, &whole[..cut]).unwrap();
        let lines = usize::from(cut >= first) + usize::from(cut == whole.len());
        assert_eq!(read_writes(&path).unwrap(), writes[..lines], "at {cut}");
    }
}

#[test]
fn a_registry_that_is_broken_is_an_error() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("writes");
    let write = team("a1", 1, "One", None).write;
    let new = || {
        let _ = std::fs::remove_file(&path);
        Registry::create(&path).unwrap()
    };
    let registry = new();
    // The file of another run is not written over.
    assert!(Registry::create(&path).is_err());
    registry.starts(&write).unwrap();
    registry.starts(&write).unwrap();
    assert!(read_writes(&path).is_err());
    let registry = new();
    registry.ends("a1", &Ok(())).unwrap();
    assert!(read_writes(&path).is_err());
    let registry = new();
    registry.starts(&write).unwrap();
    registry.ends("a1", &Ok(())).unwrap();
    registry.ends("a1", &Ok(())).unwrap();
    assert!(read_writes(&path).is_err());
    new();
    std::fs::write(&path, "{}\n").unwrap();
    assert!(read_writes(&path).is_err());
    let mut file = std::fs::File::create(&path).unwrap();
    file.write_all(b"{\"Starts\n").unwrap();
    assert!(read_writes(&path).is_err());
}
