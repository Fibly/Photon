#!/usr/bin/env bash
# Windows CI steps: clippy + full feature matrix + doctor.
#
# Single source of truth: GitHub Actions (windows job) runs this exact script,
# and so can you, locally:
#
#   VCPKG_ROOT='C:\path\to\vcpkg' ./scripts/ci-windows.sh
#
# Requirements: cargo on PATH, LLVM at C:\Program Files\LLVM\bin (libclang),
# and an installed ffmpeg:x64-windows triplet under VCPKG_ROOT.
#
# PKG_CONFIG_PATH / LIBCLANG_PATH / DLL search paths are derived here from
# VCPKG_ROOT so the environment is identical everywhere.

set -u

if [ -z "${VCPKG_ROOT:-}" ]; then
  echo "error: VCPKG_ROOT must be set (e.g. 'C:\\vcpkg')" >&2
  exit 2
fi

# DLL search paths for the test binaries (MSYS form for this shell).
export PATH="$(cygpath "$VCPKG_ROOT")/installed/x64-windows/bin:$PATH"

# Tool inputs consumed by the build (Windows form, `;`-separated).
export PKG_CONFIG_PATH="${VCPKG_ROOT}\\installed\\x64-windows\\lib\\pkgconfig;${VCPKG_ROOT}\\installed\\x64-windows\\debug\\lib\\pkgconfig"
export LIBCLANG_PATH="C:\\Program Files\\LLVM\\bin"

echo "== cargo: $(cargo --version)"
echo "== DLL dir: $(cygpath "$VCPKG_ROOT")/installed/x64-windows/bin"

set -o pipefail
fail=0
log="${TMPDIR:-/tmp}/mpe-ci.log"
: > "$log"

run() {
  echo "### cargo $*"
  cargo "$@" 2>&1 | tee -a "$log" || fail=1
}

run clippy --features full-stack --all-targets -- -D warnings
run clippy --all-features --all-targets -- -D warnings
run check
run test --lib
run test --lib --features audio
run test --lib --features vulkan
run check --features ffmpeg
run test --lib --features "ffmpeg audio"
run test --lib --features full-stack
run test --lib --all-features
run check --features full-stack --examples
run test --features full-stack --test playback_integration

echo "### cargo run --features full-stack -- --doctor"
cargo run --features full-stack -- --doctor 2>&1 | tee -a "$log" || fail=1

if [ "$fail" -ne 0 ]; then
  echo "=================================================="
  echo "CI steps FAILED. Interesting log lines:"
  grep -E "FAILED|panicked at|^error" "$log" | tail -n 20 || true
  exit 1
fi

echo "== all steps passed"
