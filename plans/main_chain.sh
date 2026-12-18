#!/usr/bin/env bash
# Sequential main measurement chain (2026-12-17). Plans run one after another so they do not share the box.
set -uo pipefail
cd /workspace/go-data-lab
source /workspace/toolchains/env.sh
export PATH=$HOME/.cargo/bin:$PATH
log(){ echo "$(date +%FT%T%z) $*"; }
run(){ log "START $1"; nice -n 5 tools/.venv/bin/python harness/run.py --plan plans/$1 --out results/$2; log "END $1 rc=$?"; }
run main_full.toml main-full
run main_profile.toml main-profile
run main_table.toml main-table
run main_startup_small.toml main-startup-small
log "START main_stress"
plans/main_stress.sh; log "END main_stress rc=$?"
log CHAIN_DONE
