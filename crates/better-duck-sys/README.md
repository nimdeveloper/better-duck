# better-duck-sys

Vendored DuckDB C API bindings for the [`better-duck`](https://github.com/nimdeveloper/better-duck)
workspace — an internal replacement for the external
[`libduckdb-sys`](https://crates.io/crates/libduckdb-sys) crate.

DuckDB's C++ source is vendored in two companion crates that this crate
build-depends on — [`better-duck-bundled`](../better-duck-bundled) (core, JSON,
Parquet) and [`better-duck-bundled-icu`](../better-duck-bundled-icu) (ICU, only
fetched when the `icu` feature is on). They are split out because the sources
together exceed crates.io's per-crate size limit. The sources come from a
specific tagged release of [`duckdb/duckdb`](https://github.com/duckdb/duckdb)
and are compiled from source by `build.rs` on every build — there is no runtime download and no git
submodule anywhere in this crate or its build. FFI bindings
(`src/bindings.rs`) are pregenerated and checked in, not produced by
`bindgen` at consumer build time, so building this crate never requires
LLVM/clang.

## Regenerating the vendored source and bindings

Only needed when bumping the DuckDB version. Requires `git`, `python3`, and
LLVM/clang (for `bindgen`) on the machine running it — not on a consumer's
machine.

```sh
cargo run -p xtask -- upgrade-duckdb --tag v2.0.1 --v2-bindings
```

This clones `duckdb/duckdb` at the given tag into a temporary directory
(deleted afterward — never left behind as a submodule), calls DuckDB's own
`scripts/package_build.py` to get the amalgamated (unity-build) source file
list, repackages it as `better-duck-bundled/archive/duckdb.tar.gz` and
`better-duck-bundled-icu/archive/duckdb-icu.tar.gz`, and regenerates
`src/bindings.rs` via `bindgen`. Review the diff, then commit the archives and
`bindings.rs`.

## Features

| Feature | Default | Effect |
|---|---|---|
| `json` | — | Compiles in DuckDB's JSON extension |
| `parquet` | — | Compiles in DuckDB's Parquet extension |
