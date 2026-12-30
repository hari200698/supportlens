#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
project="${SUPPORTLENS_PROJECT:?Set SUPPORTLENS_PROJECT}"
test "$(gcloud projects describe "$project" --format='value(projectNumber)')" = "${SUPPORTLENS_NUMBER:?Set SUPPORTLENS_NUMBER}"
if [[ "${1:-}" == "--cleanup" ]]; then
  exec .venv/bin/python -u control.py --cleanup
fi
test ! -e pilot-state.json || { echo 'Existing run. Inspect pilot-state.json and use bash trial.sh --cleanup'; exit 1; }
active="$(gcloud dataflow jobs list --project="$project" --region=us-central1 --status=active --format='value(id)')"
test -z "$active" || { echo 'Active jobs found. Stop for review.'; exit 1; }
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install 'apache-beam[gcp]==2.78.0' setuptools wheel build
python -m unittest -v test_monitor
python - <<'PY'
import json,runner,collections
from lifecycle import differences
expected=json.load(open('expected.json'))
actual=[list(runner.transform(x).values()) for x in open('records.jsonl','rb').read().splitlines()]
if actual!=expected or len(actual)!=24917:raise ValueError('bundle mismatch')
print('Preflight verified',len(actual))
PY
read -rp 'Check gross project cost including credits in Billing. Enter USD already used (blank aborts): ' cost
python - "$cost" <<'PY'
import sys
if not 0<=float(sys.argv[1])<=8:sys.exit('Reserve $2 for trial. Stop for review.')
PY
read -rp 'Two workers. Stay connected and monitor until cleanup. Type LAUNCH to proceed: ' answer
[[ "$answer" == LAUNCH ]] || exit 1
python -u control.py --launch 2>&1 | tee trial.log
python - <<'PY'
import json
s=json.load(open('pilot-state.json'))
r=json.load(open(s['name']+'.receipt.json'))
if r['terminal']!='JOB_STATE_DRAINED' or r['missing'] or r['extra'] or r['rows']!=25017:
    raise SystemExit('Review final receipt and trial.log')
print(r)
PY
echo
