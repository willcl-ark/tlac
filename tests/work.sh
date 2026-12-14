#!/usr/bin/env bash
set -euo pipefail
D=$(cd "$(dirname "$0")" && pwd)
R=$(dirname "$D")
T=$R/tlac.sh
W=$(mktemp -d)
trap 'rm -rf "$W"' EXIT

TLA_OUT="$W/r1" TLAC_THREADS=4 TLAC_CC_JOBS=${TLAC_CC_JOBS:-2} \
  TLAC_MAX="PoolSize,StepWork,NoopHeavyWork,act:PoolSize" \
  TLAC_MAX_TOPK=3 TLAC_MAX_JSON="$W/r1.json" \
  "$T" "$D/specs" m_work m_work 60 > /dev/null

mkdir -p "$W/d1" "$W/d2"
TLA_OUT="$W/sym" TLAC_THREADS=2 TLAC_CC_JOBS=${TLAC_CC_JOBS:-2} \
  TLAC_MAX="PoolSize,StepWork,NoopHeavyWork" TLAC_MAX_JSON="$W/sym.json" \
  "$T" "$D/specs" m_work m_work_sym 60 > /dev/null

TLA_OUT="$W/cons" TLAC_THREADS=2 TLAC_CC_JOBS=${TLAC_CC_JOBS:-2} \
  TLAC_MAX="PoolSize,StepWork" TLAC_MAX_JSON="$W/cons.json" \
  "$T" "$D/specs" m_work m_work_cons 60 > /dev/null

TLA_OUT="$W/disk" TLAC_THREADS=2 TLAC_CC_JOBS=${TLAC_CC_JOBS:-2} \
  TLAC_DISK="$W/d1" TLAC_MAX="PoolSize,StepWork,NoopHeavyWork" TLAC_MAX_JSON="$W/disk.json" \
  "$T" "$D/specs" m_work m_work 60 > /dev/null

TLA_OUT="$W/orac" TLAC_THREADS=2 TLAC_CC_JOBS=${TLAC_CC_JOBS:-2} \
  TLAC_ORACLE=1000 TLAC_MAX="PoolSize,StepWork" \
  "$T" "$D/specs" m_work m_work 60 > /dev/null

TLA_OUT="$W/dorac" TLAC_THREADS=2 TLAC_CC_JOBS=${TLAC_CC_JOBS:-2} \
  TLAC_DISK="$W/d2" TLAC_ORACLE=1000 TLAC_MAX="PoolSize,StepWork" \
  "$T" "$D/specs" m_work m_work 60 > /dev/null

set +e
TLA_OUT="$W/lim1" TLAC_THREADS=2 TLAC_CC_JOBS=${TLAC_CC_JOBS:-2} \
  TLAC_MAX="StepWork" TLAC_MAX_LIMIT="StepWork:8" TLAC_MAX_JSON="$W/lim1.json" \
  "$T" "$D/specs" m_work m_work 60 > /dev/null
RC1=$?
TLA_OUT="$W/lim2" TLAC_THREADS=2 TLAC_CC_JOBS=${TLAC_CC_JOBS:-2} \
  TLAC_MAX="StepWork" TLAC_MAX_LIMIT="StepWork@ResolveStep:6" TLAC_MAX_JSON="$W/lim2.json" \
  "$T" "$D/specs" m_work m_work 60 > /dev/null
RC2=$?
TLA_OUT="$W/lim3" TLAC_THREADS=2 TLAC_CC_JOBS=${TLAC_CC_JOBS:-2} \
  TLAC_MAX="PoolSize" TLAC_MAX_LIMIT="PoolSize:4" TLAC_MAX_JSON="$W/lim3.json" \
  "$T" "$D/specs" m_work m_work 60 > /dev/null
RC3=$?
L4=$(TLA_OUT="$W/div0" TLAC_THREADS=1 TLAC_CC_JOBS=${TLAC_CC_JOBS:-2} \
  TLAC_MAX="ActDivZero" "$T" "$D/specs" m_work m_work 60)
RC4=$?
set -e

[ "$RC1" = 12 ] || { echo "FAIL lim1 rc=$RC1"; exit 1; }
[ "$RC2" = 12 ] || { echo "FAIL lim2 rc=$RC2"; exit 1; }
[ "$RC3" = 12 ] || { echo "FAIL lim3 rc=$RC3"; exit 1; }
[ "$RC4" = 255 ] || { echo "FAIL div0 rc=$RC4 ($L4)"; exit 1; }
grep -q 'The second argument of \\div is 0' "$W/div0/tlac/tests/m_work/m_work.out"

python3 - "$W" << 'PY'
import json, os, sys
W = sys.argv[1]
r1 = json.load(open(os.path.join(W, "r1.json")))
assert r1["complete"] is True and r1["budget_exceeded"] is False
sm = {x["name"]: x for x in r1["state_max"]}
am = {x["name"]: x for x in r1["action_max"]}
assert sm["PoolSize"]["max"] == 5
assert am["PoolSize"]["max"] == 5
assert am["StepWork"]["max"] == 9 and am["StepWork"]["action"] == "RecvInvalidTx"
assert am["NoopHeavyWork"]["max"] == 28 and am["NoopHeavyWork"]["action"] == "RecvDupProbe"
assert len(am["StepWork"]["top_k"]) == 3
assert am["StepWork"]["top_k"][0]["value"] == 9
assert len(am["StepWork"]["top_k"][0]["trace"]) >= 2
assert am["StepWork"]["top_k"][0]["trace"][-1]["action"] == "RecvInvalidTx"
pa = {x["action"]: x for x in am["StepWork"]["per_action"]}
assert {k: v["max"] for k, v in pa.items()} == {
    "RecvValidTx": 3, "RecvOrphan": 3, "RecvInvalidTx": 9, "RecvDupProbe": 6, "ResolveStep": 7
}

sym = json.load(open(os.path.join(W, "sym.json")))
assert {x["name"]: x["max"] for x in sym["action_max"]} == {"StepWork": 9, "NoopHeavyWork": 28}
assert {x["name"]: x["max"] for x in sym["state_max"]} == {"PoolSize": 5}

cons = json.load(open(os.path.join(W, "cons.json")))
assert {x["name"]: x["max"] for x in cons["action_max"]} == {"StepWork": 7}
assert {x["name"]: x["max"] for x in cons["state_max"]} == {"PoolSize": 4}

disk = json.load(open(os.path.join(W, "disk.json")))
assert {x["name"]: x["max"] for x in disk["action_max"]} == {"StepWork": 9, "NoopHeavyWork": 28}
assert {x["name"]: x["max"] for x in disk["state_max"]} == {"PoolSize": 5}
assert len(disk["action_max"][0]["top_k"][0]["trace"]) >= 2

for fn, needle in [("lim1.json", "StepWork"), ("lim2.json", "ResolveStep"), ("lim3.json", "PoolSize")]:
    lj = json.load(open(os.path.join(W, fn)))
    assert lj["budget_exceeded"] is True and needle in lj["budget_error"], (fn, lj)
PY

TLA_OUT="$W/g1" TLAC_THREADS=4 TLAC_CC_JOBS=${TLAC_CC_JOBS:-2} \
  TLAC_MAX="PoolSize,StepWork,AttackerCost" \
  TLAC_WORK_BURST="StepWork:3" \
  TLAC_WORK_CYCLE="StepWork" \
  TLAC_WORK_MACRO="StepWork:RecvValidTx,RecvOrphan,RecvInvalidTx,RecvDupProbe" \
  TLAC_MAX_JSON="$W/g1.json" \
  "$T" "$D/specs" m_work m_work 60 > /dev/null

TLA_OUT="$W/g2" TLAC_THREADS=2 TLAC_CC_JOBS=${TLAC_CC_JOBS:-2} \
  TLAC_MAX="StepWork,AttackerCost" \
  TLAC_WORK_CYCLE="StepWork/AttackerCost" \
  TLAC_MAX_JSON="$W/g2.json" \
  "$T" "$D/specs" m_work m_work 60 > /dev/null

TLA_OUT="$W/g3" TLAC_THREADS=2 TLAC_CC_JOBS=${TLAC_CC_JOBS:-2} \
  TLAC_MAX="W,C" TLAC_WORK_CYCLE="W" TLAC_MAX_JSON="$W/g3.json" \
  "$T" "$D/specs" m_work_graph m_work_graph 60 > /dev/null

TLA_OUT="$W/g4" TLAC_THREADS=2 TLAC_CC_JOBS=${TLAC_CC_JOBS:-2} \
  TLAC_MAX="W,C" TLAC_WORK_CYCLE="W/C" TLAC_MAX_JSON="$W/g4.json" \
  "$T" "$D/specs" m_work_graph m_work_graph 60 > /dev/null

TLA_OUT="$W/g5" TLAC_THREADS=2 TLAC_CC_JOBS=${TLAC_CC_JOBS:-2} \
  TLAC_MAX="W" TLAC_WORK_MACRO="W:ToA" TLAC_MAX_JSON="$W/g5.json" \
  "$T" "$D/specs" m_work_graph m_work_loop 60 > /dev/null

set +e
TLA_OUT="$W/gl1" TLAC_THREADS=2 TLAC_CC_JOBS=${TLAC_CC_JOBS:-2} \
  TLAC_MAX="StepWork" TLAC_WORK_BURST="StepWork:3" TLAC_WORK_BURST_LIMIT=20 \
  TLAC_MAX_JSON="$W/gl1.json" "$T" "$D/specs" m_work m_work 60 > /dev/null
GRC1=$?
TLA_OUT="$W/gl2" TLAC_THREADS=2 TLAC_CC_JOBS=${TLAC_CC_JOBS:-2} \
  TLAC_MAX="StepWork,AttackerCost" TLAC_WORK_CYCLE="StepWork/AttackerCost" TLAC_WORK_CYCLE_LIMIT=10 \
  TLAC_MAX_JSON="$W/gl2.json" "$T" "$D/specs" m_work m_work 60 > /dev/null
GRC2=$?
TLA_OUT="$W/gl3" TLAC_THREADS=2 TLAC_CC_JOBS=${TLAC_CC_JOBS:-2} \
  TLAC_MAX="StepWork" TLAC_WORK_MACRO="StepWork:RecvValidTx,RecvOrphan,RecvInvalidTx,RecvDupProbe" \
  TLAC_WORK_MACRO_LIMIT=15 TLAC_MAX_JSON="$W/gl3.json" "$T" "$D/specs" m_work m_work 60 > /dev/null
GRC3=$?
mkdir -p "$W/d3"
TLA_OUT="$W/gdisk" TLAC_THREADS=2 TLAC_CC_JOBS=${TLAC_CC_JOBS:-2} \
  TLAC_DISK="$W/d3" TLAC_MAX="StepWork" TLAC_WORK_BURST="StepWork:2" \
  "$T" "$D/specs" m_work m_work 60 > /dev/null
GRC4=$?
set -e

[ "$GRC1" = 12 ] || { echo "FAIL gl1 rc=$GRC1"; exit 1; }
[ "$GRC2" = 12 ] || { echo "FAIL gl2 rc=$GRC2"; exit 1; }
[ "$GRC3" = 12 ] || { echo "FAIL gl3 rc=$GRC3"; exit 1; }
[ "$GRC4" = 4 ] || { echo "FAIL gdisk rc=$GRC4"; exit 1; }

python3 - "$W" << 'PY'
import json, os, sys
W = sys.argv[1]
g1 = json.load(open(os.path.join(W, "g1.json")))["graph"]
assert g1["burst"]["max"] == 27 and len(g1["burst"]["steps"]) == 3
assert g1["cycle"]["unbounded"] is False and g1["cycle"]["num"] == 6 and g1["cycle"]["den"] == 1
assert g1["macro"]["unbounded"] is False and g1["macro"]["max"] == 16 and g1["macro"]["trigger_action"] == "RecvValidTx" and g1["macro"]["internal_steps"] == 2

g2 = json.load(open(os.path.join(W, "g2.json")))["graph"]
assert g2["cycle"]["unbounded"] is True and g2["cycle"]["num"] == 6 and g2["cycle"]["cycle_steps"][0]["action"] == "RecvDupProbe"

g3 = json.load(open(os.path.join(W, "g3.json")))["graph"]
assert g3["cycle"]["unbounded"] is False and g3["cycle"]["num"] == 13 and g3["cycle"]["den"] == 3 and len(g3["cycle"]["cycle_steps"]) == 3

g4 = json.load(open(os.path.join(W, "g4.json")))["graph"]
assert g4["cycle"]["unbounded"] is False and g4["cycle"]["num"] == 13 and g4["cycle"]["den"] == 2 and len(g4["cycle"]["cycle_steps"]) == 3

g5 = json.load(open(os.path.join(W, "g5.json")))["graph"]
assert g5["macro"]["unbounded"] is True and g5["macro"]["max"] == 8 and g5["macro"]["trigger_action"] == "ToA"

for fn, key in [("gl1.json", "burst"), ("gl2.json", "cycle"), ("gl3.json", "macro")]:
    d = json.load(open(os.path.join(W, fn)))
    assert d["budget_exceeded"] is True and d["graph"][key]["exceeded"] is True, (fn, d)
PY

set +e
python3 "$R/tools/scale_work.py" "$D/specs" m_work --base-cfg m_work \
  --sweep "MaxMempool=2,3,4,5;MaxOrphans=2,3,4,5" \
  --max "PoolSize,StepWork" \
  --burst "StepWork:3" \
  --cycle "StepWork" \
  --macro "StepWork:RecvValidTx,RecvOrphan,RecvInvalidTx,RecvDupProbe" \
  --weights "macro:StepWork=0.05" --extrapolate 100 --budget-ms 600 \
  --fail-on-budget --out "$W/scale.json" > /dev/null
SRC1=$?
python3 "$R/tools/scale_work.py" "$D/specs" m_work --base-cfg m_work \
  --sweep "MaxMempool=2,3,4,5;MaxOrphans=2,3,4,5" \
  --max "StepWork" \
  --weights "action:StepWork=0.05" --extrapolate 100 --budget-ms 600 \
  --fail-on-superlinear --fail-on-budget --out "$W/scale_ok.json" > /dev/null
SRC2=$?
set -e

[ "$SRC1" = 12 ] || { echo "FAIL scale fail-on-budget rc=$SRC1"; exit 1; }
[ "$SRC2" = 0 ] || { echo "FAIL scale linear ok rc=$SRC2"; exit 1; }

python3 - "$W" << 'PY'
import json, os, sys
W = sys.argv[1]
s1 = json.load(open(os.path.join(W, "scale.json")))
assert s1["metrics"]["action:StepWork"]["class"] == "O(N)"
assert s1["metrics"]["macro:StepWork"]["class"] == "O(N^2)"
assert s1["metrics"]["macro:StepWork"]["superlinear"] is True
assert abs(s1["metrics"]["macro:StepWork"]["extrapolated"] - 15350.0) < 1e-3
assert s1["envelope"]["exceeds_budget"] is True
assert abs(s1["envelope"]["predicted_ms"] - 767.5) < 1e-2

s2 = json.load(open(os.path.join(W, "scale_ok.json")))
assert s2["metrics"]["action:StepWork"]["class"] == "O(N)"
assert s2["envelope"]["exceeds_budget"] is False
PY

SAN="-fsanitize=address,undefined -fno-sanitize-recover=all -g -O1"
FC=${CC:-gcc}
TLA_OUT="$W/fl" TLAC_CC_JOBS=${TLAC_CC_JOBS:-2} TLAC_FUZZ_LIB=1 \
  TLAC_MAX="PoolSize,StepWork" TLAC_FUZZ_CFLAGS="$SAN" CC="$FC" \
  "$T" "$D/specs" m_work m_work 60 > /dev/null
FD=$(find "$W/fl/tlac" -type d -name m_work | head -1)
"$FC" $SAN -Wall -Wextra -I"$FD" "$D/fuzz_cost_test.c" "$FD/libtlac_model.a" -pthread -o "$W/fuzz_cost"
ASAN_OPTIONS=detect_leaks=1 UBSAN_OPTIONS=print_stacktrace=1:halt_on_error=1 "$W/fuzz_cost" "$W/g1.json" > /dev/null
ASAN_OPTIONS=detect_leaks=1 UBSAN_OPTIONS=print_stacktrace=1:halt_on_error=1 TLAC_BFS_JOBS=4 "$W/fuzz_cost" "$W/g1.json" > /dev/null

echo "ALL WORK STAGE 1+2+3+4 TESTS PASSED"
