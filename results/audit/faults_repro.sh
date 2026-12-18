#!/usr/bin/env bash
# Audit-only reproduction of the stress faults cells, outputs kept under results/audit/probe_out (stress driver deletes its lakes).
set -u
cd /workspace/go-data-lab
source /workspace/toolchains/env.sh
A=results/audit/probe_out
declare -A CMD=( [python]="impl/python/.venv/bin/python impl/python/etl.py" [dotnet]="impl/dotnet/dotdata etl" [java]="impl/java/bin/javadata etl" [julia]="impl/julia/jldata etl" )
for tag in faults_1pct faults_10pct; do
  for row in python dotnet java julia; do
    out=$A/${tag}_$row; rm -rf "$out"
    nice -n 10 ${CMD[$row]} --raw data/scale/$tag --lake "$out" --workers 8 --force > "$A/${tag}_$row.stdout" 2> "$A/${tag}_$row.stderr"
    echo "$tag $row exit=$?"
  done
done
