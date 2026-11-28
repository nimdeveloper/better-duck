//! The bundled DuckDB ICU extension C++ source archive that
//! `better-duck-sys` compiles when its `icu` feature is enabled.
//!
//! This crate contains no code of its own beyond [`archive_path`]; it exists
//! only to carry `archive/duckdb-icu.tar.gz` so that `better-duck-sys` stays
//! under crates.io's package size limit. It is an implementation detail of
//! `better-duck-sys` — depend on `better-duck` instead.

use std::path::PathBuf;

/// Absolute path of the bundled ICU source archive (`duckdb-icu.tar.gz`).
///
/// The archive's root holds a `manifest-icu.json` (DuckDB version, ICU source
/// list, ICU include directories) next to a `duckdb/` source tree that is
/// meant to be extracted over the core archive's tree.
pub fn archive_path() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("archive").join("duckdb-icu.tar.gz")
}
