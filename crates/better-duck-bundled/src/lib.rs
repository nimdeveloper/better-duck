//! The bundled DuckDB C++ source archive (core, `core_functions`, JSON and
//! Parquet) that `better-duck-sys` compiles.
//!
//! This crate contains no code of its own beyond [`archive_path`]; it exists
//! only to carry `archive/duckdb.tar.gz` so that `better-duck-sys` stays under
//! crates.io's package size limit. It is an implementation detail of
//! `better-duck-sys` — depend on `better-duck` instead.

use std::path::PathBuf;

/// Absolute path of the bundled source archive (`duckdb.tar.gz`).
///
/// The archive's root holds a `manifest.json` (DuckDB version, source list,
/// include directories) next to a `duckdb/` source tree.
pub fn archive_path() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("archive").join("duckdb.tar.gz")
}
