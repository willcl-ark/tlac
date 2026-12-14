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

echo "ALL WORK STAGE 1 TESTS PASSED"
