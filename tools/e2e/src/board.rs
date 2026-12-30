//! The schema of the scenarios: small, and with every rule that makes a replica reject a write.

use crate::MARK;
use zemdb_core::{DataType, OwnerIdentity, Schema, TableSchema};

/// - `teams(id, name)`, of nobody, so that the clients write over each other, with a unique name.
/// - `players(id, owner, team)`, each of its owner, in a team that exists, or in none.
/// - `votes(voter, round, team)`, immutable, one for each voter and round, for a team that exists.
///
/// Each table has the column of the mark of the last write of the row ([`MARK`]).
pub fn board() -> Schema {
    let teams = TableSchema::builder("teams")
        .table_id(0)
        .primary_key("id", DataType::Int)
        .column("name", DataType::String)
        .column(MARK, DataType::String)
        .unique("teams_name", ["name"]);
    let players = TableSchema::builder("players")
        .table_id(1)
        .primary_key("id", DataType::Int)
        .column("owner", DataType::String)
        .nullable_column("team", DataType::Int)
        .column(MARK, DataType::String)
        .owner("owner", OwnerIdentity::ClientId)
        .foreign_key("players_team", ["team"], "teams");
    let votes = TableSchema::builder("votes")
        .table_id(2)
        .primary_key("voter", DataType::String)
        .primary_key("round", DataType::Int)
        .column("team", DataType::Int)
        .column(MARK, DataType::String)
        .owner("voter", OwnerIdentity::ClientId)
        .immutable()
        .foreign_key("votes_team", ["team"], "teams");
    let tables = [teams, players, votes].into_iter();
    let schema = tables.fold(Schema::builder(), |schema, table| schema.table(table));
    schema.build()
}
