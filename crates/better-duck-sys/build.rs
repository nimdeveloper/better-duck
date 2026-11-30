//! Extracts the bundled DuckDB source archive into `OUT_DIR` and compiles it
//! into a static `duckdb` library, driven by a `manifest.json` file inside the
//! archive (produced by `xtask upgrade-duckdb`, see the repo root `xtask` crate).
//!
//! The archive does not live in this crate: it is carried by the
//! `better-duck-bundled` build-dependency (core, `core_functions`, JSON,
//! Parquet) and, when the `icu` feature is on, `better-duck-bundled-icu`
//! (extracted over the core tree). Splitting them keeps each published crate
//! under crates.io's package size limit.
//!
//! No network access, no git submodule, no `bindgen`/LLVM requirement here —
//! the manifest lists exactly which translation units to compile, and
//! `src/bindings.rs` (checked into this crate, not generated at build time)
//! is the pregenerated FFI surface. Regenerating either is a maintainer-only
//! action; see `xtask/src/main.rs`.

use std::{
    env, fs,
    path::{Path, PathBuf},
};

use serde::Deserialize;

/// The subset of DuckDB's own manifest that this build needs. Written by
/// `xtask upgrade-duckdb` alongside the bundled source tree, then packed into
/// `better-duck-bundled`'s `duckdb.tar.gz` at its root.
#[derive(Deserialize)]
struct Manifest {
    /// The DuckDB release tag this archive was vendored from, e.g. `"v1.4.2"`
    /// — surfaced as `DUCKDB_VENDORED_VERSION` for `src/lib.rs` to re-export.
    duckdb_version: String,
    /// Source files to compile, relative to the archive root, always included.
    sources: Vec<String>,
    /// Additional source files to compile only when the `json` feature is on.
    json_sources: Vec<String>,
    /// Additional source files to compile only when the `parquet` feature is on.
    parquet_sources: Vec<String>,
    /// `-I` include directories, relative to the archive root.
    include_dirs: Vec<String>,
}

/// The manifest of `better-duck-bundled-icu`'s archive (`manifest-icu.json`):
/// the ICU translation units and include directories, merged into the core
/// manifest's when the `icu` feature is on.
#[cfg(feature = "icu")]
#[derive(Deserialize)]
struct IcuManifest {
    /// Must equal the core manifest's `duckdb_version`.
    duckdb_version: String,
    sources: Vec<String>,
    include_dirs: Vec<String>,
}

fn main() {
    println!("cargo:rerun-if-changed=build.rs");

    // Loadable-extension mode: a `.duckdb_extension` is loaded *into* a running
    // DuckDB and must NOT bring its own copy — it calls the host through the
    // `duckdb_ext_api_v1` pointer table instead. So compile and link nothing here.
    // `DUCKDB_VENDORED_VERSION` still needs a value for `src/lib.rs` to re-export;
    // read it from the archive's manifest without compiling any C++.
    if cfg!(feature = "loadable-extension") {
        let archive = better_duck_bundled::archive_path();
        println!("cargo:rerun-if-changed={}", archive.display());
        let out_dir = PathBuf::from(env::var("OUT_DIR").expect("set by cargo"));
        let extracted = out_dir.join("duckdb-src");
        extract_archive(&archive, &extracted);
        let manifest: Manifest = serde_json::from_str(
            &fs::read_to_string(extracted.join("manifest.json")).expect("manifest"),
        )
        .expect("manifest json");
        println!("cargo:rustc-env=DUCKDB_VENDORED_VERSION={}", manifest.duckdb_version);
        return;
    }

    let out_dir = PathBuf::from(env::var("OUT_DIR").expect("set by cargo"));
    let archive = better_duck_bundled::archive_path();
    println!("cargo:rerun-if-changed={}", archive.display());

    let extracted = out_dir.join("duckdb-src");
    extract_archive(&archive, &extracted);

    let manifest_path = extracted.join("manifest.json");
    // `mut` only matters with the `icu` feature (its include dirs are merged in below).
    #[cfg_attr(not(feature = "icu"), allow(unused_mut))]
    let mut manifest: Manifest = serde_json::from_str(
        &fs::read_to_string(&manifest_path)
            .unwrap_or_else(|e| panic!("failed to read {}: {e}", manifest_path.display())),
    )
    .unwrap_or_else(|e| panic!("failed to parse {}: {e}", manifest_path.display()));

    println!("cargo:rustc-env=DUCKDB_VENDORED_VERSION={}", manifest.duckdb_version);

    let mut build = cc::Build::new();
    build.cpp(true).std("c++17").warnings(false);

    // DuckDB's own release builds define NDEBUG; that turns `D_ASSERT` (which expands to the C
    // `assert`) into a no-op. Without it, a non-optimised (dev-profile) build keeps the asserts
    // live, and DuckDB 2.0.1 does not compile that way: `variant_shredding.cpp` calls
    // `IsVariantStringType` inside a `D_ASSERT` but declares it only under `D_ASSERT_IS_ENABLED`
    // (a different condition). Internal DuckDB assertions are for DuckDB's developers anyway.
    build.define("NDEBUG", None);

    let target = env::var("TARGET").unwrap_or_default();
    if target.contains("msvc") {
        // DuckDB's unity-build files (notably `ub_src_optimizer.cpp` since 2.0) hold more
        // sections than a regular COFF object can describe; MSVC stops with `C1128` unless the
        // big-object format is enabled.
        build.flag("/bigobj");
        // DuckDB throws and catches C++ exceptions constantly (errors, interrupts). Without
        // `/EHsc` MSVC does not emit unwind semantics: destructors do not run while an exception
        // propagates, so locks stay held and state leaks, and a throw can escape into Rust
        // ("Rust cannot catch foreign exceptions"). `cc` does not add it, CMake does.
        build.flag("/EHsc");
    }
    if target.contains("windows") && !target.contains("gnu") {
        // Without this, DuckDB's `DUCKDB_API` macro expands to
        // `__declspec(dllimport)` on MSVC (its default assumption is a DLL
        // build) — fatal for a static library, where a dllimport'd symbol
        // can't also be defined in the same translation unit.
        build.define("DUCKDB_STATIC_BUILD", None);
    }

    for src in &manifest.sources {
        build.file(extracted.join(src));
    }

    if cfg!(feature = "json") {
        build.define("DUCKDB_EXTENSION_JSON_LINKED", None);
        for src in &manifest.json_sources {
            build.file(extracted.join(src));
        }
    }
    if cfg!(feature = "parquet") {
        build.define("DUCKDB_EXTENSION_PARQUET_LINKED", None);
        for src in &manifest.parquet_sources {
            build.file(extracted.join(src));
        }
    }
    #[cfg(feature = "icu")]
    {
        // The generated loader references ICU's init symbols once we define this, so the
        // sources MUST be present — extract the ICU archive over the core tree and merge
        // its manifest in.
        let icu_archive = better_duck_bundled_icu::archive_path();
        println!("cargo:rerun-if-changed={}", icu_archive.display());
        extract_archive(&icu_archive, &extracted);
        let icu_manifest_path = extracted.join("manifest-icu.json");
        let icu: IcuManifest = serde_json::from_str(
            &fs::read_to_string(&icu_manifest_path)
                .unwrap_or_else(|e| panic!("failed to read {}: {e}", icu_manifest_path.display())),
        )
        .unwrap_or_else(|e| panic!("failed to parse {}: {e}", icu_manifest_path.display()));
        assert_eq!(
            icu.duckdb_version, manifest.duckdb_version,
            "better-duck-bundled ({}) and better-duck-bundled-icu ({}) were vendored from different DuckDB versions; their crate versions must match better-duck-sys's",
            manifest.duckdb_version, icu.duckdb_version,
        );
        build.define("DUCKDB_EXTENSION_ICU_LINKED", None);
        manifest.include_dirs.extend(icu.include_dirs);
        for src in &icu.sources {
            build.file(extracted.join(src));
        }
        for dir in &manifest.include_dirs {
            build.include(extracted.join(dir));
        }
    }
    #[cfg(not(feature = "icu"))]
    for dir in &manifest.include_dirs {
        build.include(extracted.join(dir));
    }

    build.compile("duckdb");
}

/// Extracts `archive` into `dest`, always overwriting. `OUT_DIR` (and so
/// `dest`) persists across builds even when `cargo:rerun-if-changed` causes
/// this build script to rerun for an unrelated reason — a "skip if `dest`
/// looks populated" fast path would silently keep compiling a stale
/// extraction after the archive changes, so this always re-extracts instead;
/// `tar` unpacking a few thousand small files is negligible next to the C++
/// compile that follows.
fn extract_archive(
    archive: &Path,
    dest: &Path,
) {
    let file = fs::File::open(archive)
        .unwrap_or_else(|e| panic!("failed to open {}: {e}", archive.display()));
    let decompressed = flate2::read::GzDecoder::new(file);
    let mut archive = tar::Archive::new(decompressed);
    fs::create_dir_all(dest).unwrap_or_else(|e| panic!("failed to create {}: {e}", dest.display()));
    archive
        .unpack(dest)
        .unwrap_or_else(|e| panic!("failed to extract vendored DuckDB source: {e}"));
}
