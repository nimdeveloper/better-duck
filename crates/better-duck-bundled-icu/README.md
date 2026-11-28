# better-duck-bundled-icu

The bundled DuckDB ICU extension C++ sources, compiled by
[`better-duck-sys`](https://crates.io/crates/better-duck-sys) when its `icu`
feature is enabled.

This is an implementation detail of the [`better-duck`](https://crates.io/crates/better-duck)
workspace: ICU is split out of `better-duck-bundled` (it is ~45% of the bundled
sources) so builds that don't use `icu` never download it. Do not depend on it
directly.

The archive is regenerated with `cargo run -p xtask -- upgrade-duckdb <tag>`.
