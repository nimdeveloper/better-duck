#![allow(missing_docs)]
//! Transaction management tests: commit, rollback, nested savepoints, test_transaction.

use better_duck_diesel::DuckDbConnection;
use diesel::{connection::SimpleConnection, prelude::*};

diesel::table! {
    tx_items (id) {
        id  -> Integer,
        val -> Text,
    }
}

fn mem_conn() -> DuckDbConnection {
    let mut c = DuckDbConnection::establish(":memory:").expect("open in-memory DuckDB");
    c.batch_execute("CREATE TABLE tx_items (id INTEGER PRIMARY KEY, val VARCHAR NOT NULL)")
        .expect("create table");
    c
}

fn count(conn: &mut DuckDbConnection) -> i64 {
    tx_items::table.count().first(conn).unwrap()
}

// Commit

#[test]
fn transaction_commit_persists() {
    let mut conn = mem_conn();
    conn.transaction(|conn| {
        diesel::insert_into(tx_items::table)
            .values((tx_items::id.eq(1), tx_items::val.eq("committed")))
            .execute(conn)
    })
    .unwrap();
    assert_eq!(count(&mut conn), 1);
    let v: String = tx_items::table.select(tx_items::val).first(&mut conn).unwrap();
    assert_eq!(v, "committed");
}

// Rollback

#[test]
fn transaction_rollback_discards() {
    let mut conn = mem_conn();
    let _ = conn.transaction(|conn| -> QueryResult<()> {
        diesel::insert_into(tx_items::table)
            .values((tx_items::id.eq(1), tx_items::val.eq("discarded")))
            .execute(conn)?;
        Err(diesel::result::Error::RollbackTransaction)
    });
    assert_eq!(count(&mut conn), 0);
}

#[test]
fn transaction_error_aborts() {
    let mut conn = mem_conn();
    let result = conn.transaction(|conn| -> QueryResult<()> {
        diesel::insert_into(tx_items::table)
            .values((tx_items::id.eq(1), tx_items::val.eq("will_not_commit")))
            .execute(conn)?;
        // Force an error by violating the PK constraint.
        diesel::insert_into(tx_items::table)
            .values((tx_items::id.eq(1), tx_items::val.eq("duplicate_pk")))
            .execute(conn)?;
        Ok(())
    });
    assert!(result.is_err());
    assert_eq!(count(&mut conn), 0);
}

/// Cached prepared statements must execute on the connection that opened the
/// transaction. Preparing them on a separate DuckDB connection auto-commits the
/// write, so the rollback below would silently keep the row.
///
/// The repeated SQL is deliberate: the first execution populates Diesel's
/// statement cache, and the second reuses the cached prepared statement. The
/// cached path is the one that regressed.
#[test]
fn cached_statements_share_the_transaction_that_prepared_them() {
    let mut conn = mem_conn();

    // Prime the statement cache outside any transaction.
    diesel::insert_into(tx_items::table)
        .values((tx_items::id.eq(1), tx_items::val.eq("primed")))
        .execute(&mut conn)
        .unwrap();
    assert_eq!(count(&mut conn), 1);

    let _ = conn.transaction(|conn| -> QueryResult<()> {
        // Same statement shape as above, so this reuses the cached handle.
        diesel::insert_into(tx_items::table)
            .values((tx_items::id.eq(2), tx_items::val.eq("rolled_back")))
            .execute(conn)?;
        assert_eq!(count(conn), 2, "insert must be visible inside its transaction");
        Err(diesel::result::Error::RollbackTransaction)
    });

    assert_eq!(count(&mut conn), 1, "rolled-back cached insert must not persist");
}

/// DuckDB has no savepoints, so a nested `transaction` is refused up front: it returns an error,
/// its closure never runs, and the outer transaction is left usable and still commits.
#[test]
fn nested_transaction_is_refused_and_outer_still_commits() {
    let mut conn = mem_conn();
    conn.transaction(|outer| {
        diesel::insert_into(tx_items::table)
            .values((tx_items::id.eq(1), tx_items::val.eq("outer")))
            .execute(outer)?;

        let mut inner_ran = false;
        let nested = outer.transaction(|inner| -> QueryResult<()> {
            inner_ran = true;
            diesel::insert_into(tx_items::table)
                .values((tx_items::id.eq(2), tx_items::val.eq("inner")))
                .execute(inner)?;
            Ok(())
        });
        assert!(nested.is_err(), "a nested transaction must be refused");
        assert!(!inner_ran, "the nested closure must not run");

        // The outer transaction was not poisoned: it still sees and keeps its own row.
        let n: i64 = tx_items::table.count().first(outer)?;
        assert_eq!(n, 1);
        QueryResult::Ok(())
    })
    .unwrap();

    assert_eq!(count(&mut conn), 1);
    let v: String = tx_items::table.select(tx_items::val).first(&mut conn).unwrap();
    assert_eq!(v, "outer");
}

#[test]
fn nested_inner_commit_outer_rollback_discards_everything() {
    let mut conn = mem_conn();
    let result = conn.transaction(|outer| -> QueryResult<()> {
        diesel::insert_into(tx_items::table)
            .values((tx_items::id.eq(1), tx_items::val.eq("outer")))
            .execute(outer)?;
        outer.transaction(|inner| {
            diesel::insert_into(tx_items::table)
                .values((tx_items::id.eq(2), tx_items::val.eq("inner")))
                .execute(inner)
        })?;
        assert_eq!(tx_items::table.count().first::<i64>(outer)?, 2);
        Err(diesel::result::Error::RollbackTransaction)
    });

    assert!(result.is_err());
    assert_eq!(count(&mut conn), 0);
}

#[test]
fn nested_inner_commit_then_outer_database_error_rolls_back_everything() {
    let mut conn = mem_conn();
    let result = conn.transaction(|outer| -> QueryResult<()> {
        outer.transaction(|inner| {
            diesel::insert_into(tx_items::table)
                .values((tx_items::id.eq(1), tx_items::val.eq("inner")))
                .execute(inner)
        })?;
        diesel::insert_into(tx_items::table)
            .values((tx_items::id.eq(1), tx_items::val.eq("duplicate")))
            .execute(outer)?;
        Ok(())
    });

    assert!(result.is_err());
    assert_eq!(count(&mut conn), 0);
    diesel::insert_into(tx_items::table)
        .values((tx_items::id.eq(2), tx_items::val.eq("recovered")))
        .execute(&mut conn)
        .unwrap();
    assert_eq!(count(&mut conn), 1);
}

// test_transaction

#[test]
fn test_transaction_always_rolls_back() {
    let mut conn = mem_conn();
    conn.test_transaction(|conn| -> QueryResult<()> {
        diesel::insert_into(tx_items::table)
            .values((tx_items::id.eq(1), tx_items::val.eq("ephemeral")))
            .execute(conn)?;
        let n: i64 = tx_items::table.count().first(conn)?;
        assert_eq!(n, 1);
        Ok(())
    });
    // After test_transaction the connection sees no rows.
    assert_eq!(count(&mut conn), 0);
}
