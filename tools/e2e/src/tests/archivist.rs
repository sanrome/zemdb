use super::*;
use zemdb_core::PrimaryKey;

fn op(seq: u64, id: i64) -> SequencedOperation {
    SequencedOperation::new(seq, Operation::delete(0, PrimaryKey::single(id), 7))
}

fn log(ops: Vec<SequencedOperation>) -> Log {
    let mut log = Log(Ok(BTreeMap::new()));
    log.take(ops);
    log
}

#[test]
fn a_log_is_whole_however_its_operations_came() {
    let mut log = log(vec![op(2, 20), op(3, 30)]);
    log.take(vec![op(1, 10), op(2, 20)]);
    let whole = log.up_to(3).unwrap();
    assert_eq!(whole, [op(1, 10), op(2, 20), op(3, 30)]);
    assert_eq!(log.up_to(2).unwrap(), whole[..2]);
}

#[test]
fn an_operation_that_did_not_come_is_an_error() {
    let log = log(vec![op(1, 10), op(3, 30)]);
    for head in [3, 4] {
        let err = log.up_to(head).unwrap_err().to_string();
        assert!(err.contains("did not receive 2"), "{err}");
    }
}

#[test]
fn two_operations_at_a_sequence_are_an_error_for_good() {
    let mut log = log(vec![op(1, 10), op(1, 11)]);
    log.take(vec![op(1, 10), op(2, 20)]);
    let err = log.up_to(2).unwrap_err().to_string();
    assert!(err.contains("Two operations at 1"), "{err}");
}
