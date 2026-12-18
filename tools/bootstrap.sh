#!/usr/bin/env bash
# One-command build of every implementation from its lockfile (go, python, rust, java) plus the verifier venv.
#   tools/bootstrap.sh            build what is missing
#   tools/bootstrap.sh --force    rebuild venvs and binaries from scratch
# Lockfiles: impl/go/go.sum (module hashes), impl/rust/Cargo.lock (crate checksums, --locked), impl/python/requirements.lock and
# tools/requirements.lock (generated 2026-12-14 with: uv pip compile --generate-hashes --no-header -o <lock> <requirements.txt>; installed with --require-hashes). Build times are printed per impl.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"; cd "$ROOT"
FORCE=0; [[ "${1:-}" == "--force" ]] && FORCE=1
PY=${PYTHON:-python3.13}
t() { local s=$(date +%s.%N); "$@"; local e=$(date +%s.%N); awk -v s="$s" -v e="$e" -v n="$1" 'BEGIN{printf "[bootstrap] build time %.1f s\n", e-s}'; }

venv() {  # venv DIR REQUIREMENTS
  if [[ $FORCE == 1 || ! -x "$1/bin/python" ]] || ! "$1/bin/python" -c 'import sys' 2>/dev/null; then
    rm -rf "$1"; $PY -m venv "$1"
    "$1/bin/python" -m pip install -q --upgrade pip
    if [[ "$2" == *.lock ]]; then
      "$1/bin/python" -m pip install -q --require-hashes -r "$2"   # every artifact hash-pinned
    else
      "$1/bin/python" -m pip install -q -r "$2"
    fi
  fi
}

echo "[bootstrap] verifier venv (tools/.venv)"; t venv tools/.venv tools/requirements.lock

echo "[bootstrap] go"
command -v go >/dev/null || { echo "go toolchain missing (needs go1.27.3)"; exit 1; }
build_go() { (cd impl/go && CGO_ENABLED=0 go build -mod=readonly -trimpath -ldflags='-s -w' -o bin/godata . && (cd iceberg && CGO_ENABLED=0 go build -mod=readonly -trimpath -ldflags='-s -w' -o ../bin/godata-iceberg .)); }
t build_go

echo "[bootstrap] python (production track + language-native reference row, shared venv)"
t venv impl/python/.venv impl/python/requirements.lock
impl/python/.venv/bin/python impl/python-native/version.py
impl/python/.venv/bin/python impl/python/version.py

echo "[bootstrap] rust"
if ! command -v rustup >/dev/null && [[ ! -x $HOME/.cargo/bin/rustup ]]; then
  curl -sSf https://sh.rustup.rs | sh -s -- -y --profile minimal --default-toolchain none --no-modify-path
fi
export PATH="$HOME/.cargo/bin:$PATH"
build_rust() { (cd impl/rust && rustup toolchain install --profile minimal "$(sed -n 's/^channel = "\(.*\)"/\1/p' rust-toolchain.toml)" >/dev/null && cargo build --release --locked --workspace -q); }
[[ $FORCE == 1 ]] && (cd impl/rust && cargo clean -q)
t build_rust
impl/rust/target/release/rsdata version

echo "[bootstrap] java (Temurin 25 + Maven from /workspace/toolchains, see toolchains/install_toolchains.sh)"
if [[ -f /workspace/toolchains/env.sh ]]; then
  build_java() { (source /workspace/toolchains/env.sh && cd impl/java && mvn -q -B compile); }
  t build_java
  impl/java/bin/javadata version
else echo "[bootstrap] java toolchain missing: run /workspace/toolchains/install_toolchains.sh"; fi

echo "[bootstrap] dotnet (SDK 11.0.101 from /workspace/toolchains)"
if [[ -f /workspace/toolchains/env.sh ]]; then
  build_dotnet() { (source /workspace/toolchains/env.sh && cd impl/dotnet && nice -n 19 dotnet build -c Release -o artifacts -v q); }
  t build_dotnet
  impl/dotnet/dotdata version
else echo "[bootstrap] dotnet toolchain missing: run /workspace/toolchains/install_toolchains.sh"; fi

echo "[bootstrap] julia row (Julia 1.13.5 from /workspace/toolchains; packages pinned by impl/julia/Manifest.toml)"
if [[ -x /workspace/toolchains/julia/bin/julia ]]; then
  inst_julia() { JULIA_DEPOT_PATH=/workspace/toolchains/julia-depot /workspace/toolchains/julia/bin/julia --project=impl/julia --startup-file=no -e 'using Pkg; Pkg.instantiate()'; }
  t inst_julia
  impl/julia/jldata version
else echo "[bootstrap] julia toolchain missing: run /workspace/toolchains/install_toolchains.sh"; fi

echo "[bootstrap] done. Next: tools/.venv/bin/python harness/probe.py && tools/.venv/bin/python harness/run.py --plan plans/smoke.toml"
