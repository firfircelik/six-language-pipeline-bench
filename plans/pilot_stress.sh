#!/usr/bin/env bash
# PILOT stress driver launcher (not results). Usage: nohup plans/pilot_stress.sh > results/pilot-2026-12-15/driver.log 2>&1 &
set -uo pipefail
cd "$(dirname "$0")/.."
mkdir -p results/pilot-2026-12-15
echo $$ > results/pilot-2026-12-15/driver.pid
rm -f results/pilot-2026-12-15/DONE
nice -n 5 tools/.venv/bin/python plans/pilot_stress.py "$@"
