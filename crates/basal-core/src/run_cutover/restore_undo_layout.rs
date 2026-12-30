use rusqlite::{Connection, OptionalExtension};

use crate::{CoreError, Result};

const DDL: &str = include_str!("restore_undo_v79.sql");

/// Check the private layout against the migration itself, including inline
/// constraints, the scopes of partial indexes and the bodies of triggers.
/// SQLite stores this DDL without the terminating semicolon; it folds ADD
/// COLUMN into the earlier table definition instead of keeping the ALTER.
pub(super) fn check_ddl(conn: &Connection, ddl: &'static str, layout: &str) -> Result<()> {
    let mut definition =
        conn.prepare_cached("SELECT sql FROM main.sqlite_schema WHERE name=?1 AND type=?2")?;
    for (name, kind, expected, is_added_column) in objects(ddl) {
        let actual: Option<String> = definition
            .query_row((name, kind), |row| row.get(0))
            .optional()?;
        let matches = actual.is_some_and(|sql| {
            if is_added_column {
                sql.contains(expected)
            } else {
                sql == expected
            }
        });
        if !matches {
            return Err(CoreError::Corrupt(format!(
                "incompatible schema 79: missing or changed {layout} layout for {name}"
            )));
        }
    }
    Ok(())
}

pub(super) fn check(conn: &Connection) -> Result<()> {
    check_ddl(conn, DDL, "Undo")
}

/// A pre-79 run-log fixture has neither column. A current store must have
/// both with their original guards before the cutover copies their values.
pub(crate) fn schedule_columns(conn: &Connection) -> Result<Option<[&'static str; 2]>> {
    let columns: (bool, bool) = conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM pragma_table_info('schedules', 'main') WHERE name='generation'),
                EXISTS (SELECT 1 FROM pragma_table_info('schedule_fires', 'main') WHERE name='generation')",
        [],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    let column = |table| {
        objects(DDL)
            .find_map(|(name, _, ddl, added)| (added && name == table).then_some(ddl))
            .expect("schedule generation in Undo migration")
    };
    match columns {
        (false, false) => Ok(None),
        (true, true) => {
            let columns = [column("schedules"), column("schedule_fires")];
            for (table, ddl) in ["schedules", "schedule_fires"].into_iter().zip(columns) {
                let sql: String = conn.query_row(
                    "SELECT sql FROM main.sqlite_schema WHERE name=?1 AND type='table'",
                    [table],
                    |row| row.get(0),
                )?;
                if !sql.contains(ddl) {
                    return Err(CoreError::Corrupt(format!(
                        "unexpected {table} generation layout"
                    )));
                }
            }
            Ok(Some(columns))
        }
        _ => Err(CoreError::Corrupt(
            "partial schedule generation layout".into(),
        )),
    }
}

fn objects(
    ddl: &'static str,
) -> impl Iterator<Item = (&'static str, &'static str, &'static str, bool)> {
    ddl.trim().split("\n\n").map(|block| {
        let mut ddl = block.trim().trim_end_matches(';');
        while ddl.starts_with("--") {
            ddl = ddl.split_once('\n').expect("DDL follows its comment").1;
        }
        if let Some(alter) = ddl.strip_prefix("ALTER TABLE ") {
            let (name, column) = alter
                .split_once(" ADD COLUMN ")
                .expect("ADD COLUMN statement");
            return (name, "table", column, true);
        }
        for (prefix, kind) in [
            ("CREATE TABLE ", "table"),
            ("CREATE INDEX ", "index"),
            ("CREATE UNIQUE INDEX ", "index"),
            ("CREATE TRIGGER ", "trigger"),
        ] {
            if let Some(rest) = ddl.strip_prefix(prefix) {
                return (
                    rest.split_whitespace().next().expect("DDL object name"),
                    kind,
                    ddl,
                    false,
                );
            }
        }
        unreachable!("unknown restore layout statement: {ddl}");
    })
}
