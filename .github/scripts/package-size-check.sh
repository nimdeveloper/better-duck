#!/usr/bin/env bash
# Package every publishable crate (in one invocation so unpublished path dependencies resolve)
# and fail if any .crate exceeds crates.io's upload limit. Used by CI preflight and the
# publish workflow so an oversized package is caught before `cargo publish`, not by a 413.
set -euo pipefail

LIMIT_BYTES=$((10 * 1024 * 1024))   # crates.io: max upload size is 10485760 bytes
CRATES=(
  better-duck-bundled
  better-duck-bundled-icu
  better-duck-sys
  better-duck-macros
  better-duck-core
  better-duck-diesel
  better-duck-tauri
)

args=()
for c in "${CRATES[@]}"; do args+=(-p "$c"); done
cargo package "${args[@]}" --no-verify --allow-dirty --locked

# Look where cargo actually wrote the packages (honours CARGO_TARGET_DIR) and only at the
# version just packaged, never at stale files from an earlier run.
meta="$(cargo metadata --no-deps --format-version 1)"
target_dir="$(jq -r '.target_directory' <<<"$meta")"
version="$(jq -r '.packages[] | select(.name == "better-duck-core") | .version' <<<"$meta")"

status=0
for c in "${CRATES[@]}"; do
  f="$target_dir/package/$c-$version.crate"
  if [ ! -f "$f" ]; then
    echo "::error::expected $f was not produced by cargo package"
    status=1
    continue
  fi
  size=$(stat -c %s "$f")
  printf '%-26s %9d bytes (%s)\n' "$c" "$size" "$(basename "$f")"
  if [ "$size" -ge "$LIMIT_BYTES" ]; then
    echo "::error::$c is $size bytes, over the crates.io limit of $LIMIT_BYTES"
    status=1
  fi
done
exit $status
