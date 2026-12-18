#!/usr/bin/env bash
# MAIN stress driver launcher. Do NOT start while plans/pilot_stress.py is running.
set -uo pipefail
cd "$(dirname "$0")/.."
if pgrep -f "plans/pilot_stress.py" >/dev/null; then echo "pilot driver still running; not starting main stress" >&2; exit 4; fi
mkdir -p results/main-stress
echo $$ > results/main-stress/driver.pid
nice -n 5 tools/.venv/bin/python plans/main_stress.py "$@"
