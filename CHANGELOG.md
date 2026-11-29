# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

---

## [Unreleased]

## [1.5.0] — 2026-11-29

> **Versioning change.** better-duck now mirrors DuckDB's release lines: `1.5.x` bundles DuckDB 1.5
> (C API v1) and is maintained on the `v1.5-variegata` branch; `2.0.x` will bundle DuckDB 2.0 on
> `v2.0-cyanoptera`. The patch number is better-duck's own. `0.1.0-beta.7` and `0.1.0-beta.8` were
> tagged but **never published to crates.io** (the last published version was `0.1.0-beta.6`), so
> 1.5.0 is the first release since beta.6 and includes everything from beta.7 and beta.8 below.
> The three source/binding crates `better-duck-sys`, `better-duck-bundled` and
> `better-duck-bundled-icu` are pinned to each other with exact (`=`) requirements and must be
> published together.

### `better-duck-core`

#### Fixed

- `QueryControl::interrupt` could deliver `duckdb_interrupt` to the *next* query: the generation check
  and the FFI call were not atomic with respect to a query finishing (visible through the async
  interrupt-on-drop path). Both are now serialized against `advance_query` by a small gate mutex.

#### Changed

- Added an `#[ignore]`d stress variant of the dropped-query-future test
  (`dropped_query_future_stress`, 100 drop/recover cycles); CI runs it on Windows with a step timeout,
  where the interrupt-on-drop path was seen to hang intermittently.

### Workspace

#### Changed

- Every publishable crate is now packaged in CI preflight (`.github/scripts/package-size-check.sh`)
  and checked against crates.io's 10 MiB upload limit, so an oversized package fails CI instead of
  failing at `cargo publish` with a 413.
- `.cargo/audit.toml` records the accepted informational advisories (unmaintained `chrono`,
  `chrono-tz`, `proc-macro-error`; unsound `glib` 0.18 via Tauri) with reasons; the audit reports
  no vulnerabilities. Updated the yanked `yoke-derive` (0.8.3 → 0.8.4) in the lockfile.
- **DuckDB upstream monitor rewritten** (it had failed every night since duckdb-web dropped its
  `docs/current|lts|preview` directories). It now runs one matrix leg per better-duck line — 1.5
  (`v1.5-variegata`, 1.5.x releases only) and 2.0 (`v2.0-cyanoptera`, every 2.x release plus the next
  minor while it is in development) — each with its own state artifact and `duckdb-line:<line>`
  issue label, reads numbered docs directories, drops the LTS tracking, no longer fails when a
  document is missing, and treats the Gemini release analysis as optional.
- Git flow: one long-lived branch per DuckDB line (`v1.5-variegata`, `v2.0-cyanoptera`).
- **Publish workflow reworked.** It now validates the tag against the workspace version and its line
  branch before any CI, publishes all seven crates (`better-duck-tauri` was missing) with one
  dependency-ordered `cargo publish`, skips crates already on crates.io so a failed release can be
  resumed, supports crates.io Trusted Publishing (falling back to `CARGO_REGISTRY_TOKEN`), attaches the
  published `.crate` files to the GitHub release, computes SLSA provenance over all of them (it
  covered only `better-duck-core`, from a locally re-packaged copy), optionally publishes
  `@better-duck/tauri` to npm, and adds a dry-run `workflow_dispatch`. Alpha and rc tags are accepted.
- `better-duck-sys` ships its own README on crates.io; `better-duck-tauri` no longer packages its
  npm lockfile.

### `better-duck-sys`

#### Changed

- **The bundled DuckDB C++ sources moved out of `better-duck-sys` into two new companion crates,
  `better-duck-bundled` (core, `core_functions`, JSON, Parquet) and `better-duck-bundled-icu` (ICU).**
  The single `vendor/duckdb.tar.gz` had grown to 10.5 MiB packaged, over crates.io's 10 MiB
  per-crate limit, so `better-duck-sys` could no longer be published. Each crate is now well under
  it (`better-duck-sys` is bindings and `build.rs` only). `better-duck-sys` build-depends on them;
  `better-duck-bundled-icu` is only fetched when the `icu` feature is enabled, so builds that don't
  use ICU download about 5 MB less. No public API or feature flag changes — they are an
  implementation detail, not meant to be depended on directly.
- `xtask upgrade-duckdb` now emits both archives, with reproducible (fixed-mtime) tar entries.
- The three crates must be published in lockstep, sources first (the publish workflow does this).
- **Bundled DuckDB updated from v1.5.5 to v1.5.6** (#63). The 1.5.6 C header was regenerated from a
  new API spec (new version/deprecation/unstable gating macros, reordered declarations), but the
  exported C API is unchanged: the same 546 functions and type definitions bind identically, and the
  only addition to `bindings.rs` is five `DUCKDB_API_*` version/surface constants. No Rust API
  changes. The capability ledger (403 retained C API methods) was re-audited against the 1.5.6 docs
  and still reconciles.

### Security

- Resolved RUSTSEC-2026-0386 (`tokio` → 1.54.1), RUSTSEC-2026-0594 (`cookie` → 0.18.3),
  RUSTSEC-2026-0592 (`url` → 2.5.9), RUSTSEC-2026-0486 (`rustix` → 1.1.6) and RUSTSEC-2026-0442
  (`arrow-data` → 60.2.0) by updating transitive dependencies in `Cargo.lock`. No code changes:
  `better-duck` does not use `tokio::io::unix::AsyncFd`, and the others are reached only through
  `better-duck-tauri`'s dependencies (`tauri`, `arrow`). (#73–#77)

## [0.1.0-beta.8] — 2026-10-11

### `better-duck-core`

#### Added

- **Columnar read/write** (new feature `columnar`, also enabled by `udf`): read a query result in
  DuckDB's native columnar batches with `DuckResult::fetch_chunk`; do zero-copy fixed-width column
  reads via `VectorRef::as_slice::<T: FixedWidth>` (plus `validity`); and build a chunk from scratch
  (`DataChunkHandle::new` / `vector_mut` / `set_len` / `reset`,
  `VectorMut::set_row_valid` / `set_row_validity`) to bulk-insert it with
  `Appender::append_chunk_handle` / `set_chunk_default`. The `columnar` feature exposes these without
  pulling in the `udf` proc-macro dependency, and `Error::MixedIterationMode` guards against mixing
  row-by-row and chunk iteration on the same result.
- **Schema type introspection**: `TableDescription` gained `column_count()` and
  `column_type(index) -> Option<TypeInfo>`, so a table's column *types* can be read by index —
  alongside the existing column names and `DEFAULT` flags — without issuing a query.
- **Named-parameter execution**: `Connection::execute_with_named` (and the underlying
  `RawConnection::execute_with_named`) prepares a statement and binds `$name`-style parameters by
  name in a single call, over the existing `CachedStatement::bind_named` primitive. An unknown name
  returns `Error::InvalidParameterName`.

#### Fixed

- **Potential UB on failed `prepare`**: `result_from_duckdb_prepare` now null-checks the pointer
  returned by `duckdb_prepare_error` before passing it to `CStr::from_ptr`. DuckDB returns null when
  a failed prepare has no message, which would otherwise be dereferenced — the same guard already
  protects `result_from_duckdb_result`.

## [0.1.0-beta.7] — 2026-10-01

### `better-duck-core`

#### Added

- **Arrow import** (feature `arrow`): `Connection::register_arrow` registers an Arrow C Data
  Interface stream as a queryable DuckDB view, returning an `ArrowView` RAII guard that drops the
  view on scope exit. The bridge is the C Data Interface only — no Arrow library is linked — so it
  round-trips with the existing `query_arrow` export. Internally adds the non-deprecated
  `schema_from_arrow` / `chunk_from_arrow` chunk-conversion path (Arrow schema/array → DuckDB
  `DataChunk`), used by the forthcoming `polars` feature.
- **Polars interop** (feature `polars`, which implies `arrow`): `Connection::query_polars` collects
  a query result into a Polars `DataFrame`, and `Connection::register_polars` materializes a
  `DataFrame` into a DuckDB table. Both bridge through the Arrow C Data Interface via `polars-arrow`
  — no `arrow-rs`, no IPC, no JSON copy.
- **`time` crate interop** (feature `time`): the `time` crate's `Date`, `Time`, `PrimitiveDateTime`,
  `OffsetDateTime`, and `Duration` implement `AppendAble`, so they can be bound as query parameters
  and appended to appenders. Coexists with `chrono`.
- **`uuid` crate interop** (feature `uuid`): `From` conversions both ways between the native
  `DuckUuid` and `uuid::Uuid`.
- **Bundled ICU extension** (feature `icu`): compiles DuckDB's ICU extension into the static
  library, so named IANA timezones (`AT TIME ZONE 'America/New_York'`) and Unicode collations work
  without a runtime `INSTALL`/`LOAD`. (`xtask upgrade-duckdb` gained a `--skip-bindings` flag and
  Windows path-portability fixes for regenerating the vendored archive.)
- **Loadable DuckDB extensions in Rust** (feature `loadable-extension`, **experimental**): build a
  `.duckdb_extension` with no C++ glue. `#[duckdb_entrypoint]` generates the C entrypoint DuckDB's
  loader calls; in this mode no DuckDB is linked and every FFI call is routed through the host's
  `duckdb_ext_api_v1` function-pointer table (`Connection::open_from_raw` wraps the host database
  without taking ownership). See `examples/extension/`. Relies on DuckDB's unstable C extension API.

---

## [0.1.0-beta.6] — 2026-09-28

Primarily a `better-duck-tauri` release: a second backend, runtime capability-scope
enforcement, and an example app, plus a **breaking** plugin-name fix. `better-duck-core` /
`-diesel` / `-macros` / `-sys` are version-bumped with the workspace but are functionally
unchanged since beta.5.

### `better-duck-tauri`

#### Breaking

- **Plugin renamed `duck` → `better-duck-tauri`.** The runtime plugin name now matches the ACL
  permission namespace (derived from the crate name): the invoke prefix is
  `plugin:better-duck-tauri|…` and capabilities grant `better-duck-tauri:*`. Under beta.5's `duck`
  name no capability could authorize the commands — every invoke was denied — so the plugin was
  unusable in a real capability-gated app.

#### Added

- **Diesel-native backend** (`diesel::init` / `diesel::Builder`): an r2d2 pool of
  `DuckDbConnection`s per connection string, `embed_migrations!` migrations via `MigrationHarness`
  run through the crash-safe backup protocol, and dynamic SQL executed on the pooled connection's
  underlying core connection.
- **Capability-file scope enforcement** (`scope::Entry` + `global_scope_schema`): `load`, `import`,
  and `export` enforce the merged `GlobalScope` / `CommandScope` at runtime — deny-first, then
  require an allow-match, with traversal-safe, component-aware path matching.
- **Per-platform default checkpoint strategies** (`Builder::checkpoint_platform_defaults`).
- **`@better-duck/tauri` dist-js** build and a complete **example app** (`examples/tauri-app`).

#### Fixed / hardened

- Path-scope traversal bypass (`..` rejected; whole-component matching).
- `on_connect` hooks now run once per pooled connection (were re-run on every checkout).
- `export` runs the statement filter; chrono kept consistent in the `backend-diesel` feature.

### Infrastructure

- CI: Android arm64 cross-build (`cargo-ndk`), a dedicated Tauri-plugin job with the Linux
  GTK/webkit deps, cached DuckDB C builds, and Pages docs that now include the plugin.

---

## [0.1.0-beta.5] — 2026-09-27

Adds a Tauri v2 plugin and an opt-in Arrow export path; the rest is release
tooling. No breaking changes to the core / diesel APIs.

### `better-duck-core`

- **Arrow export (`feature = "arrow"`).** Opt-in export of a query result through
  the Arrow C Data Interface, with **no added dependencies** — the stable ABI
  structs and their `release` callbacks are defined in-crate. A downstream
  consumer with `arrow-rs` can reinterpret the exported handles as
  `FFI_ArrowSchema` / `FFI_ArrowArray` and build `RecordBatch`es / Arrow IPC.

### `better-duck-tauri` (new)

- Tauri v2 plugin exposing better-duck to the webview as a local-analytics
  engine: guarded `load` / `close` / `select` / `execute` commands plus raw SQL
  behind an opt-in capability; bulk `appendRows`; Parquet/CSV/JSON import &
  export; `loadExtension`; schema introspection (`tables` / `columns` /
  `explain`); row-JSON results by default with an opt-in `queryArrow` (Arrow IPC)
  via the `arrow` feature; result streaming over an `ipc::Channel` with
  `interrupt`; a security policy (read-only, path / connection allow-lists,
  statement-kind + network gating); transactional migrations with a crash-safe
  backup protocol and `revert`; and composable checkpoint strategies. Two
  interchangeable backends (`backend-core` default, `backend-diesel`) behind one
  frontend API.

### Infrastructure

- Publish workflow: registry token via `CARGO_REGISTRY_TOKEN` (dropped the
  deprecated `cargo login <token>` / `cargo publish --token`); publish-then-digest
  ordering so the SLSA digest can package the core crate; a GitHub release job
  that uses the changelog section for the tag, with an optional best-effort AI
  summary intro.
- CI speedups: cache the compiled DuckDB C library across jobs (invalidated on
  the vendored sources / toolchain), `CARGO_INCREMENTAL=0`, and a prebuilt
  `cargo-llvm-cov` binary instead of building it from source.
- Fixed a Windows CI hang: the `spatial` extension download in the geometry test
  now runs under a timeout and cleanly skips instead of blocking the job.

---

## [0.1.0-beta.4] — 2026-09-26

Two themes. First, completion of full DuckDB v1.5.5 C-API coverage: the retained
surface is now **403 methods = 393 production-used + 10 documented safe
alternatives**, with no `pending` rows. Second, a large ergonomics and ORM push —
data derives (`FromRow`/`ToRow`/`DuckEnum`/`DuckStruct`), the `#[duckdb_aggregate]`
and `#[duckdb_cast]` UDF macros, `transaction!`/`params!` helpers, an extensive
Diesel DSL of DuckDB-specific SQL, calling registered UDFs through the Diesel DSL,
a spatial module, and an upstream **upcoming-version monitor** in CI. This is a
pre-1.0 beta, so some value-model contracts changed; the breaks are called out below.

### `better-duck-core`

#### Breaking

- **Metadata-preserving `DuckValue` variants.** `DuckValue::Enum` now carries a
  `DuckEnum { dict, index }` (the whole ordered dictionary + selected index) instead
  of a bare `String`; `DuckValue::Union` now carries a `DuckUnion` (full member
  schema + tag + active value) instead of `Box<DuckValue>`. A value read from an
  `ENUM`/`UNION` column now round-trips back as the *same* type rather than degrading
  to `VARCHAR`/a single-arm union. Match arms on these variants must be updated;
  read the label with `DuckEnum::label()` and the active member with
  `DuckUnion::value()`/`active_name()`.
- **New `DuckValue::TemporalInfinity { kind, sign }`.** `DATE`/`TIMESTAMP*` ±infinity
  is now a first-class, feature-independent variant instead of overflowing a finite
  `NaiveDate`/`NaiveDateTime` or erroring. Exhaustive matches on `DuckValue` must add
  an arm (the enum is `#[non_exhaustive]`, so this is a recompile, not a hard break,
  for external matches).
- **Scalar UDF bind stage.** `VScalar` gained an associated `type BindData` and a
  `fn bind(&ScalarBindInfo) -> UdfResult<BindData>`, and `invoke` now receives
  `&Self::BindData`. Hand-written `VScalar` impls must add `type BindData = ()` +
  `fn bind(_) { Ok(()) }` and the extra `invoke` parameter; the `#[duckdb_scalar]`
  macro already generates these.
- **Release panic strategy.** The workspace `[profile.release]` is now
  `panic = "unwind"` (was `abort`) so UDF callback containment is truthful in
  artifacts built here. A downstream application still controls its own panic
  strategy; under a downstream `abort`, a callback panic terminates the process.

#### Added

- **Typed values & precision.** `DuckDecimal::from_double`/`to_double` (explicit
  NaN/inf/overflow policy) and dedicated `duckdb_bind_decimal` binding; length-aware
  string writes preserving interior NULs.
- **Logical types.** `LogicalType::describe`↔`to_logical_type`, `set_alias`, and
  `Connection::register_logical_type` for custom named types; `ConfigFlag` discovery
  (`Config::flag_count`/`flag`/`flags`) and `library_version()`.
- **Catalog & appenders.** `Connection::table_names` (parser table deps),
  `TableDescription` (indexed column metadata), catalog-aware/query appenders,
  appender schema introspection + active-column projection, DEFAULT rows/cells, and
  whole-`DataChunk` ingestion.
- **Columnar/ownership.** `OwnedValue` (standalone-value introspection + 13 typed
  scalar getters), `OwnedVector` (list-size/validity mutation, slice, `copy_sel`,
  zero-copy references), `SelectionVector`, and `DataChunk::reset`.
- **UDF surface.** Aggregate functions (`VAggregate`) and overload sets, custom casts
  (`VCast`, with TRY/normal-mode routing), bound-expression folding (`Expression`),
  and lifetime-bound client contexts (`ClientContext`).
- **Runtime.** Opt-in `InstanceCache` (cache-backed opening; never changes default
  `Database::open`), the external task scheduler (`TaskState`/`execute_tasks`), the
  query-profiling tree (`ProfilingNode`), and numeric/temporal conversion helpers
  (`hugeint_to_double`/`double_to_hugeint`, `TimestampParts`, …).
- **Fallible value reads (`FromDuckValue`).** A `trait FromDuckValue` (read
  counterpart to `AppendAble`) with impls for every scalar/temporal/composite type,
  `Option<T>`, `Vec<T>` (LIST/ARRAY), and `HashMap<String, V>` (STRUCT); the legacy
  panicking `From<DuckValue>` impls now delegate to it.
- **Transactions.** `Connection::{begin, commit, rollback, transaction}` plus a RAII
  `Transaction` guard (`begin_transaction`) that rolls back on drop unless committed.
  DuckDB has no `SAVEPOINT`, so no savepoint API is exposed.
- **Extension management.** `Connection::{install_extension, load_extension,
  is_extension_loaded, ensure_extension}` (names validated), reading state from
  `duckdb_extensions()`.
- **Data derives (`derive` feature).** `#[derive(FromRow)]` (+ `ResultSet::to_structs`),
  `#[derive(ToRow)]` (append/bind a struct as one row), `#[derive(DuckEnum)]`
  (Rust unit enum ↔ DuckDB `ENUM`), and `#[derive(DuckStruct)]` (Rust struct ↔ DuckDB
  `STRUCT`), with `#[duck(rename/rename_all)]` / `#[duck_enum(...)]` attributes. Plus
  the `transaction!(conn, { … })` and `params![…]` helper macros.
- **GEOMETRY reads.** `GEOMETRY` columns (type-id 40) now read as their WKB bytes
  (`DuckValue::Blob`) instead of erroring.

**User-defined functions**
- **Table function extras** — `VTab::named_parameters()`/`supports_projection_pushdown()` (both
  defaulted, so existing simple functions are unaffected); a new opt-in `VTabLocalInit` trait for
  per-worker-thread init data, registered via `Connection::register_table_function_ext`; `extra_info`
  accessors on `BindInfo`/`InitInfo`/`TableFunctionInfo`, settable via the new
  `Connection::register_table_function_with_extra_info`. `#[duckdb_table_function]` gained
  `named_params("a", "b")` (binds fn parameters as SQL keyword parameters instead of positional —
  required if the field type is bare, optional if `Option<T>`), `projection_pushdown` (bare flag —
  DuckDB then narrows the output chunk to only the requested columns, and `write_row` correctly maps
  each written value to the right physical output slot), and `extra_info(Type, init_expr)` (wires the
  function to `Connection::register_table_function_with_extra_info` instead of the plain path)
  attribute options. `#[duckdb_scalar]` gained `state(Type, init_expr)`, wiring the function to
  `Connection::register_scalar_function_with_state` instead of the plain, stateless path.
- **`duck_projection!`/`duck_extra_info!`/`duck_state!` macros** — read the ambient
  `InitInfo`/extra-info/scalar-`State` context from inside a `#[duckdb_table_function]`/
  `#[duckdb_scalar]` function body, in the same style as the existing `duck_bail!` — no manual
  `BindInfo`/`InitInfo` handle needed. Always return an owned, cloned value (never a reference into
  the ambient thread-local context, which would be unsound to hand back to the caller); `Type` must
  be `Clone`. Panics (contained, surfaces as a query error) if called outside the matching callback.
- **Replacement scans** _(experimental)_ — `ReplacementScan` trait + `Database::register_replacement_scan`
  rewrite an unresolved table reference into a table function call, scoped per-database (matching
  `duckdb_add_replacement_scan`'s C signature) rather than per-connection. No comparable safe-Rust
  design exists in the reference `duckdb` crate — deliberately restricted in v1 to literal-parameter
  table function rewrites only; there is no way to run SQL from inside the callback (risk of
  deadlocking the connection that's mid-bind for the query triggering the scan).

#### Changed

- **Migrated off the external `libduckdb-sys` crate to a new in-house `better-duck-sys`** — vendors
  DuckDB's C++ source directly (a unity-build tree, `vendor/duckdb.tar.gz`, compiled via the `cc`
  crate at build time) with pregenerated FFI bindings checked in, so consumers never need
  `bindgen`/LLVM. No git submodule, no runtime download — see the new `xtask` crate below for how the
  vendored archive is (re)produced. The **`bundled` and `buildtime_bindgen` features are removed
  entirely** — compiling DuckDB from source is unconditional now, there's no more "no DuckDB linked"
  build mode. `json`/`parquet` still gate the equivalent extension's translation units, now via
  `better-duck-sys/json`/`better-duck-sys/parquet`.

#### Fixed

- **`duckdb_hugeint` import** — corrected in `types/value.rs`.

#### Notes

- **Documented safe alternatives (never exposed as public writes):** the
  NUL-terminated `duckdb_create_varchar`/`duckdb_bind_varchar`/`duckdb_append_varchar`/
  `duckdb_vector_assign_string_element` (superseded by the length-aware variants),
  `duckdb_open` (→ `duckdb_open_ext`), `duckdb_register_scalar_function` (→ set
  registration), `duckdb_string_is_inlined`, `duckdb_malloc`, `duckdb_create_error_data`,
  and `duckdb_scalar_function_set_bind_data_copy`.
- **Upstream DuckDB C-API defects, documented not worked around** (each avoided by the
  wrapper's tests): malformed SQL aborts `duckdb_get_table_names` and an unknown metric
  key aborts `duckdb_profiling_info_get_value` (C++ exceptions unwinding across the FFI
  boundary); the PK-appender-destroy deadlock on ART-indexed tables.

### `better-duck-diesel`

#### Added

- **DuckDB SQL DSL (`use better_duck_diesel::dsl::*;`).** A large library of DuckDB-specific
  SQL that stock Diesel doesn't ship, all typed:
  - **Operators as extension methods** — `ilike`/`not_ilike`, `similar_to`/`not_similar_to`,
    `glob`, `regexp_matches`/`not_regexp_matches`, `starts_with_op` (`^@`), and null-safe
    `is_distinct_from`/`is_not_distinct_from` (`DuckTextExpressionMethods`/`DuckExpressionMethods`).
  - **Scalar functions** — string / search / similarity (`levenshtein`, `jaro_winkler_similarity`,
    `lpad`, `split_part`, …), numeric & trig (`sqrt`, `pow`, `gcd`, `sin`, `atan2`, `mod`, `xor`,
    `bit_count`, …), regex, date/time (`date_trunc`, `strftime`, `make_timestamp`, `datediff`,
    `dayname`, `quarter`, …), UUID, hashing (`sha256`/`sha1`), encoding (`base64`, `hex`), JSON,
    `LIST`/`MAP` helpers, formatting, and utility (`version`, `typeof`).
  - **Aggregates** — general (`string_agg`, `array_agg`, `bool_and/or`, `arg_max/min`, `product`,
    `any_value`), statistical (`stddev`, `var`, `corr`, `regr_*`, `skewness`, `kurtosis`, `median`,
    …), approximate (`approx_count_distinct`, `approx_quantile`, `reservoir_quantile`,
    `quantile_cont/disc`), bitwise (`bit_and/or/xor`), and JSON (`json_group_array/object`).
- **Custom-typed value newtypes (`better_duck_diesel::values::*`)** — `TinyInt`, `UTinyInt`,
  `USmallInt`, `UInt`, `UBigInt`, `HugeInt`, `UHugeInt`, `Uuid`, `Bit`, `Bignum`: local
  `#[derive(AsExpression, FromSqlRow)]` wrappers that bind and load DuckDB-specific-typed
  values (which coherence forbids implementing directly for foreign types), closing the
  `i128`/`u128`/`UUID`/… bind+load gap.
- **UDFs through the DSL (`udf` feature).** `DuckDbConnection::inner()`/`inner_mut()` expose the
  underlying core connection for registering UDFs; a registered scalar UDF declared with
  `define_sql_function!` is then callable as a typed method in the query DSL — no raw SQL.
- **Data-derive emission (`derive` feature).** With it on, `#[derive(DuckEnum)]` and
  `#[derive(DuckStruct)]` additionally emit Diesel `FromSql`/`ToSql`, so a derived Rust
  enum/struct binds and loads at its `sql_types::DuckEnum`/`DuckStruct` column type. The four
  data derives are re-exported from `better_duck_diesel`.
- **Spatial (`spatial` feature).** `ensure_loaded(conn)` (install + load the `spatial` extension
  on demand) plus `ST_Point`, `ST_GeomFromText`, `ST_AsText`, `ST_Distance`, `ST_Area` typed DSL;
  geometries travel as WKB (`Binary`).
- **`json` feature** — bundles DuckDB's JSON extension so the JSON DSL works without a runtime
  autoload/network fetch.
- **`SharedDuckDbConnectionManager::on_connect`** — a per-connection setup hook to register UDFs
  or `LOAD` extensions on every pooled connection.

#### Fixed

- **`approx_quantile`** — the position argument is typed `FLOAT` (not `DOUBLE`), matching DuckDB's
  actual signature so the aggregate binds.
- **`strpos`/`instr`** — return `BIGINT`, matching DuckDB (was mistyped as `INTEGER`).

### Infrastructure

#### Added

- **`better-duck-sys`** — new crate vendoring DuckDB's C++ source and FFI bindings, replacing the
  external `libduckdb-sys` dependency end to end.
- **`xtask`** — maintainer-only regeneration tool: `cargo run -p xtask -- upgrade-duckdb --tag
  vX.Y.Z` shallow-clones upstream `duckdb/duckdb`, calls its own `scripts/package_build.py` for the
  amalgamated source/include list (`core_functions` — DuckDB's own build config marks it "essential,
  loaded by default" — is always linked in; `json`/`parquet` are packaged but default-off, controlled
  by `better-duck-sys`'s own Cargo features via `-D` defines at compile time), packages the archive,
  and regenerates bindings via `bindgen`. Never runs on a consumer's machine; the ephemeral clone is
  deleted afterward.
- `bench-comparison` split into four independent crates (`lib`, `core-bench`, `reference-bench`,
  `run-all`) — `better-duck-core` (via `better-duck-sys`) and the reference `duckdb` crate (via
  `libduckdb-sys`) both set `links = "duckdb"`, so they can no longer be linked into one binary, even
  as two `[[bin]]`s of the same package. Each side now runs as its own process, writing raw JSON that
  `run-all` merges into `docs/benchmarks/{results.json,REPORT.md,*.svg}`.
- `.vscode/settings.json`: `rust-analyzer.cargo.features` pinned to a consistent feature set across
  the workspace. Without it, rust-analyzer's single unified feature-resolution pass turns on
  `better-duck-core`'s default `chrono` feature while leaving `better-duck-diesel`'s own, separately
  toggled `chrono` feature off, producing a false-positive "unresolved import" on
  `better-duck-diesel`'s non-chrono `date_native` module.
- **`duckdb-monitor.yml` upcoming-version tracking** — the upstream monitor now reads DuckDB-web's
  `_config.yml` to detect the previewed next line (e.g. `2.0-dev`) and maintains a single tracking
  issue for it: created on first sight, updated in place (dated comment + refreshed body) as the
  preview evolves, and closed with a final comment once that line ships as stable. The issue number
  is preserved across runs in the state artifact (with a hidden body marker as a fallback). Preview
  C-API drift no longer spawns duplicate generic issues.

#### Fixed

- **`publish_crate.yml`** — grants the `actions: read` permission needed by the SLSA provenance step;
  the topological publish order now includes `better-duck-sys` first (`better-duck-sys` →
  `better-duck-macros` → `better-duck-core` → `better-duck-diesel`).
- **`ci.yml` feature matrix** — removed dead references to the now-removed `bundled` feature.
- **`ci.yml`'s iOS cross-build steps** were unscoped (`cargo build --target ... --verbose`, no `-p`),
  which on this virtual workspace implicitly builds every member together — unifying
  `better-duck-core`'s default `chrono` feature to "on" against `better-duck-diesel`'s expectation of
  it being off (same mechanism as the rust-analyzer fix above), breaking the non-chrono build. Scoped
  to `-p better-duck-core`, matching how the Linux/Windows test steps were already scoped.

### Still open

See the [roadmap](README.md#roadmap).

---

## [0.1.0-beta.3] — 2026-07-29

### `better-duck-core`

#### Added

**New types**
- `DuckUuid`, `DuckBit`, `DuckBignum` — new `DuckValue`/`DuckValueRef` variants and `Type`
  variants. UUID reads via the packed `duckdb_uhugeint` layout (no `duckdb_value` round-trip,
  mirroring HUGEINT); BIT/BIGNUM read via the `duckdb_string_t` layout, mirroring BLOB/VARCHAR.
  `GEOMETRY`/`VARIANT`/`ANY`/`INTEGER_LITERAL` remain unsupported — the DuckDB C API has no value
  accessor for them — and continue to panic on read.

**Shared database & pooling**
- `Database` — a shared, cloneable handle to an open DuckDB database; `Database::connect()`
  spawns connections that observe the same data, including for `:memory:` databases (unlike
  `Connection::open_in_memory()`, which gives each call an independent database).
- `Connection::try_clone()` / `Connection::database()` — open a second connection to the same
  database, or recover a shareable `Database` handle from an existing `Connection`.
- **`pool` feature** — `DuckDbConnectionManager` + `Pool`, an `r2d2` connection pool built on
  `Database`, so pooled connections share one database instead of one-per-slot.

**Async**
- **`async` feature** — `AsyncConnection`, `AsyncDatabase`, and (with `pool` also enabled)
  `AsyncPool`: a tokio-only facade over `spawn_blocking`. Bulk inserts are exposed via a scoped
  `with_appender` closure rather than a standalone handle, since `Appender` is `!Send`.
- `ResultSet` — an owned, `Send + Sync + Clone` materialized query result
  (`DuckResult::materialize()`), used by the async and pool facades to cross thread boundaries.

**User-defined functions**
- **`udf` feature** — `#[duckdb_scalar]` and `#[duckdb_table_function]` attribute macros register
  a plain Rust function as a DuckDB scalar or table function, with parameter/return types inferred
  from the Rust signature via `DuckLogicalType`. `Option<T>` propagates `NULL` explicitly; a
  `Result<T, E>` return fails the query with `E`'s message. Backed by hand-written `VScalar`/`VTab`
  traits (also usable directly) and a new `better-duck-macros` proc-macro crate, re-exported from
  `better-duck-core`. Callback panics are caught and reported as query errors under
  `panic = "unwind"`. Not yet supported: named parameters, projection pushdown, `max_threads`,
  `varargs`, LIST/STRUCT columns.

**Result API**
- `DuckResult::exists()` — peeks whether at least one row is available without consuming it.
- `DuckResult` row cache — `rewind()` replays already-pulled rows from the start.

**Generic binding**
- **Generic `LIST`/`ARRAY`/`MAP` binding** — `Vec<T>`, `Box<[T]>`, and `HashMap<K, V>` accept any
  `T`/`K`/`V` with a fixed DuckDB type (`DuckLogicalType`), converting via `Into<DuckValue>` — no
  need to pre-convert elements to `DuckValue` by hand, and empty collections work too, since the
  element type comes from the Rust type itself rather than from inspecting the first entry (which
  the untyped `DuckValue::List`/`Array`/`Map` must still do, and still can't for zero entries).
- `DuckStruct` newtype — `HashMap<String, DuckValue>` now means `MAP`; wrap it in `DuckStruct` to
  bind it as `STRUCT` (mirrors how `Blob` disambiguates `Vec<u8>` from a generic `LIST`).

**Misc**
- `Error::BackgroundTaskFailed`, `Error::Pool` — new non-exhaustive variants for the async and pool
  facades.
- `pub mod config` — `Config` and friends are now part of the public API (previously unreachable
  despite `Connection::open_with_flags` accepting one).

#### Changed

- **`Error::UNKNOWN`** now requires `Box<dyn Error + Send + Sync + 'static>` (previously
  `Box<dyn Error>`), matching `ToSqlConversionFailure`. This makes `Error` — and therefore
  `Result<T>` — `Send`, which the async facade requires. Only affects code constructing
  `Error::UNKNOWN` directly with a non-`Send` payload.
- `DuckRow` now derives `Clone`.

#### Fixed

- Deleted two stale `TODO: preserve TIME_TZ offset` comments — the offset was already preserved
  correctly on both read and write; only the comments were out of date.
- **`Decimal` insert/bind was allocating a `String` on every row** — `Decimal::to_duck()` computed
  its DuckDB `width` by `format!("{value}").len()`; replaced with integer-only digit counting
  (`checked_ilog10`), matching the allocation-free approach the `duckdb` crate itself uses.
- **`u128` (UHUGEINT) had no fast append/bind path** — only `i128` (HUGEINT) had a direct
  `AppendAble` impl calling the typed FFI functions; `u128` silently fell back to the generic
  `DuckValue`-based path (heap-allocates and destroys a `duckdb_value` per row). Added
  `AppendAble for u128` and `DuckDialect<duckdb_uhugeint> for u128`, mirroring the existing `i128`
  impls and using `duckdb_append_uhugeint`/`duckdb_bind_uhugeint` directly.
- **Every query execution heap-allocated a `Box<duckdb_result>` it didn't need** —
  `RawConnection::query`, `Statement::execute`, and `CachedStatement::execute` each boxed a
  `duckdb_result` purely to get a stable pointer for the FFI output parameter, then immediately
  copied it back out (`duckdb_result` is a small `Copy` struct with no self-referential fields, and
  `DuckResult::new` already takes it by value). Switched all three to a stack-local value, removing
  one malloc/free pair from every single query on the connection.
- **`DuckResult::count()` fully materialized every row it was about to discard** — the default
  `Iterator::count()` called `next()` in a loop, which for each row heap-allocates a `Vec<DuckValue>`
  and converts every column, even though the caller never reads the row. Added a specialized
  `count()` that advances the chunk cursor without building a `DuckRow` at all — safe because
  `count(self)` consumes the iterator, so no later call can observe the skipped cache/materialization.

**Benchmarks**
- `benches/comparison.rs` reworked: `prepared_reuse` now fairly reuses one `CachedStatement` per
  rep on the core side (previously re-prepared on every one of 100 calls, unlike the `duckdb` crate
  side it was compared against); `u128` folded into the generic type-benchmark loop now that it has
  a fast path; SVG charts show one rotated label per core/duckdb bar pair instead of a mesh-drawn
  tick label; the host/environment "System context" block was removed from `REPORT.md` and every
  SVG chart caption.

### `better-duck-diesel`

#### Added

- **`FromSql`/`ToSql` for STRUCT, MAP, UNION, ARRAY** (`DuckStruct`, `DuckMap`, `DuckUnion`,
  `DuckArray`) and for the three new core types (`DuckUuid`, `DuckBit`, `DuckBignum`).
- **Non-chrono date/time** — `date_native` is wired up; DATE/TIME/TIMESTAMP/INTERVAL/
  TIMESTAMPTZ/TIME_TZ/TIME_NS all work over Diesel without the `chrono` feature (previously the
  crate shipped with zero date/time support in a default, non-chrono build).
- **`DuckDbConnection::from_core()`** and **`pool::SharedDuckDbConnectionManager`** (`r2d2`
  feature) — an alternative to `diesel::r2d2::ConnectionManager<DuckDbConnection>` that shares one
  `better_duck_core::database::Database` across the pool instead of opening one database per
  connection. Both managers may be used side by side.

#### Fixed

- **`push_debug_binds`** — was `todo!()` (panicked on `debug_query`/`EXPLAIN`); now implemented.
- **`prepare_for_cache`** — the TODO's premise was wrong (Diesel does expose the hint); replaced
  with an accurate comment noting DuckDB's C API has a single prepare path, so there is nothing to
  honour.

### Infrastructure

#### Added

- **`better-duck-macros`** — new proc-macro crate (`#[duckdb_scalar]`, `#[duckdb_table_function]`),
  added to the workspace and to CI's feature matrix / docs / doctest / MSRV / coverage jobs.

#### Fixed

- **`publish_crate.yml` publish order** — `cargo metadata` returns workspace packages
  alphabetically, which would have tried to publish `better-duck-diesel` before its
  `better-duck-core` path dependency existed on crates.io; hardcoded the correct topological
  publish order (`better-duck-macros` → `better-duck-core` → `better-duck-diesel`).

### Still open

See the [roadmap](README.md#roadmap) — multi-arm `UNION` writes, `DECIMAL` precision, and the
exploratory `better-duck-tauri` / WASM items remain unimplemented.

---

## [0.1.0-beta.2] — 2026-06-07

First public beta of the `better-duck` workspace.  The core API is settled enough for
real use; breaking changes before `1.0` are still possible — check this file before
upgrading.

---

### `better-duck-core`

#### Added

**Connection API**
- `Connection` — safe high-level wrapper around `RawConnection`; `open`, `open_in_memory`, `open_with_flags`
- `Connection::execute` / `execute_batch` / `execute_with` — SQL execution with `$N` parameterised binds (1-based)
- `Connection::appender` — creates a bulk-insert `Appender` tied to a named table
- `CachedStatement` — reusable prepared statement that can be reset and re-executed with new bindings
- `DuckResult` / `DuckRow` — safe row-iterator over query results; `DuckResult::changes()`, `count()`
- `Send` + `Sync` implemented on `RawConnection`, `Connection`, and `CachedStatement`

**Type system**
- `DuckValue` enum — full DuckDB type coverage:
  `Null`, `Boolean`, integer types `TinyInt`–`HugeInt` (signed) and `UTinyInt`–`UHugeInt` (unsigned),
  `Float`, `Double`, `Text`, `Blob`,
  `Date`, `Time`, `TimeTz`, `TimeNs`,
  `Timestamp`, `TimestampS`, `TimestampMs`, `TimestampNs`, `TimestampTz`,
  `Interval`, `Decimal`, `Enum`, `List`, `Array`, `Struct`, `Map`, `Union`
- `DuckValueRef` — zero-copy borrowed variant; `Text`, `Blob`, and `Enum` slots use `Cow::Borrowed`; converts to `DuckValue` at any lifetime
- `DuckDialect<Raw>` trait — generic `Raw` parameter allows temporal types to pass a packed FFI struct (e.g. `duckdb_date`) directly from chunk vectors without an alloc/free round-trip; defaults to `duckdb_value` for scalar types
- `PartialEq` / `Eq` / `Hash` for `DuckValue` and `DuckValueRef` — `f32`/`f64` are canonicalised so `NaN == NaN` holds for map-key stability; `HashMap`-based variants (`Struct`, `Map`) hash order-independently
- Ergonomic `From<T>` conversions into `DuckValue` for all scalar Rust primitives, `String`, `Vec<u8>`, and container types

**Composite types**
- LIST / ARRAY — `read_list_or_array` with validity-bitmap checks; `AppendAble` for `Vec<T>` where `T: AppendAble`
- STRUCT — `build_struct` / `append_struct`; `AppendAble` for `HashMap<String, DuckValue>`
- MAP — `build_map` / `append_map`; `AppendAble` for `HashMap<DuckValue, DuckValue>`
- UNION — `read_union` helper

**Appender / binding**
- `AppendAble` trait — implemented for `bool`, all integer types, `f32`/`f64`, `String`, `Blob`, `Decimal` (optional), `HashMap<String, DuckValue>`, `HashMap<DuckValue, DuckValue>`, `Vec<T>`, dates and times (both native and chrono)
- `Appender::append` / `Appender::save` — row-at-a-time append with automatic `begin_row` / `end_row` framing

**No-chrono date/time fallback**
- `DuckDate` / `DuckTime` — lightweight date and time structs for builds without the `chrono` feature

**Feature flags**
| Flag | Default | Effect |
|---|---|---|
| `bundled` | ✓ | Compile DuckDB from source; no system library needed |
| `chrono` | ✓ | Chrono `NaiveDate`/`NaiveTime`/`NaiveDateTime`/`DateTime` support |
| `decimal` | ✓ | `rust_decimal::Decimal` support |
| `json` | — | DuckDB JSON extension |
| `parquet` | — | DuckDB Parquet extension |
| `buildtime_bindgen` | — | Regenerate FFI bindings at build time (requires LLVM/clang) |

**Benchmarks**
- `benches/my_benchmark.rs` — criterion benchmarks for `query_1000_rows`, `execute_with_param_100x`, `appender_10k_rows`
- `benches/comparison.rs` — Core-vs-CLI comparison harness over 5 workloads (CRUD basics, bulk ingest, analytical query, prepared-statement reuse, all-types scan); outputs `docs/benchmarks/REPORT.md`, `results.json`, and two SVG charts

#### Fixed

- **HUGEINT encoding** — previous implementation used `u64::MAX` (2⁶⁴−1) as a multiplier instead of a 128-bit two's-complement bit-shift; corrected to `(upper as i128) << 64 | lower as i128` for both `i128_from_hugeint` and `hugeint_from_i128`
- Text column reads switched to `String::from_utf8_lossy` to handle malformed UTF-8 data gracefully instead of panicking
- Blob `From` implementation produced the wrong `DuckValue` variant
- `Appender` construction now propagates an error on nul bytes in the table/schema name instead of panicking

---

### `better-duck-diesel`

#### Added

- `DuckDbConnection` — full Diesel 2.3 backend; implements `Connection`, `SimpleConnection`, `LoadConnection`, `TransactionManager`, `MigrationConnection`
- `DuckDbConnection::establish` — accepts `:memory:`, a bare file path, or a `duckdb://` URL prefix (prefix is stripped)
- Statement cache (`StatementCache<DuckDb, CachedStatement>`) with `prepare_cached`
- `r2d2` connection pool via the `r2d2` feature (`r2d2::ManageConnection` impl)
- `FromSql` / `ToSql` for: `bool`, `i8`/`i16`/`i32`/`i64`/`i128`, `u8`/`u16`/`u32`/`u64`, `f32`, `f64`, `String`, `Vec<u8>` (BLOB), `Vec<DuckValue>` (LIST via `DuckList`)
- `Decimal` `FromSql`/`ToSql` (optional, requires `decimal` feature)
- Chrono `FromSql`/`ToSql` for DATE, TIME, TIMESTAMP, TIMESTAMPTZ, INTERVAL, TIME_TZ, TIME_NS (optional `chrono` feature — not enabled by default)
- `duck_sql_type!` macro + SQL type markers: `DuckBigInt`, `DuckBlob`, `DuckDecimal`, `DuckEnum`, `DuckList`, `DuckMap`, `DuckTimeTz`, `DuckTimeNs`, `DuckStruct`; all re-exported for use inside Diesel `table!` blocks
- Full integration test suite: CRUD via query DSL, raw SQL, transactions, error handling, type round-trips (integers, floats, text, blob, date/time, decimal, enum, list, NULL handling), statement-cache assertions

| Flag | Default | Effect |
|---|---|---|
| `bundled` | ✓ | Inherit bundled DuckDB from `better-duck-core` |
| `decimal` | ✓ | `rust_decimal::Decimal` `FromSql`/`ToSql` |
| `chrono` | — | Chrono date/time `FromSql`/`ToSql` |
| `r2d2` | — | `r2d2` connection pool |

---

### Infrastructure

#### Added

- **GitHub Actions CI** — format check, Clippy (`-D warnings`), docs (`-D warnings`), tests on Linux / Windows / macOS, iOS cross-builds (aarch64 + x86_64 simulator), doctest job
- **Feature-combination matrix** — 10 configurations across both crates (no-default-features compile-check, bundled-only, chrono-only, decimal-only, json, parquet for core; default, +chrono, +r2d2, +all for diesel)
- **MSRV job** — `dtolnay/rust-toolchain@1.96`; `rust-version = "1.96"` pinned in `[workspace.package]`
- **Security audit** — `rustsec/audit-check` on every push/PR; advisory-only on the weekly cron
- **Coverage** — `cargo-llvm-cov` → `lcov.info` → Codecov (`continue-on-error: true` until `CODECOV_TOKEN` is provisioned)
- `Swatinem/rust-cache` on all jobs — avoids recompiling bundled DuckDB on every run
- Dependabot for Cargo + GitHub Actions (weekly, Monday)
- `CODEOWNERS`, `FUNDING.yml`, `SECURITY.md`, `CODE_OF_CONDUCT.md`, `CONTRIBUTING.md`
- Issue templates (bug report + feature request form) and PR template

---

[Unreleased]: https://github.com/nimdeveloper/better-duck/compare/v1.5.0...HEAD
[1.5.0]: https://github.com/nimdeveloper/better-duck/compare/v0.1.0-beta.6...v1.5.0
[0.1.0-beta.8]: https://github.com/nimdeveloper/better-duck/compare/v0.1.0-beta.7...v0.1.0-beta.8
[0.1.0-beta.7]: https://github.com/nimdeveloper/better-duck/compare/v0.1.0-beta.6...v0.1.0-beta.7
[0.1.0-beta.6]: https://github.com/nimdeveloper/better-duck/compare/v0.1.0-beta.5...v0.1.0-beta.6
[0.1.0-beta.5]: https://github.com/nimdeveloper/better-duck/compare/v0.1.0-beta.4...v0.1.0-beta.5
[0.1.0-beta.4]: https://github.com/nimdeveloper/better-duck/compare/v0.1.0-beta.3...v0.1.0-beta.4
[0.1.0-beta.3]: https://github.com/nimdeveloper/better-duck/releases/tag/v0.1.0-beta.3
[0.1.0-beta.2]: https://github.com/nimdeveloper/better-duck/releases/tag/v0.1.0-beta.2
