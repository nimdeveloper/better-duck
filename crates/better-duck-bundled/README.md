# better-duck-bundled

The bundled DuckDB C++ source archive (core, `core_functions`, JSON, Parquet)
compiled by [`better-duck-sys`](https://crates.io/crates/better-duck-sys).

This is an implementation detail of the [`better-duck`](https://crates.io/crates/better-duck)
workspace: it only exists to keep `better-duck-sys` under crates.io's package
size limit. Do not depend on it directly.

The archive is regenerated with `cargo run -p xtask -- upgrade-duckdb <tag>`.
