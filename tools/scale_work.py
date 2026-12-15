#!/usr/bin/env python3
import argparse
import concurrent.futures
import json
import math
import os
import re
import shutil
import subprocess
import sys
import tempfile


def solve_linear(a, b):
    n = len(b)
    m = [row[:] + [b[i]] for i, row in enumerate(a)]
    for col in range(n):
        piv = max(range(col, n), key=lambda r: abs(m[r][col]))
        if abs(m[piv][col]) < 1e-12:
            return None
        m[col], m[piv] = m[piv], m[col]
        div = m[col][col]
        for j in range(col, n + 1):
            m[col][j] /= div
        for r in range(n):
            if r == col:
                continue
            f = m[r][col]
            for j in range(col, n + 1):
                m[r][j] -= f * m[col][j]
    return [m[i][n] for i in range(n)]


def fit_ols(xs, ys, basis_fn):
    rows = [basis_fn(x) for x in xs]
    p = len(rows[0])
    if len(xs) < p:
        return None
    ata = [[0.0] * p for _ in range(p)]
    atb = [0.0] * p
    for row, y in zip(rows, ys):
        for i in range(p):
            atb[i] += row[i] * y
            for j in range(p):
                ata[i][j] += row[i] * row[j]
    coef = solve_linear(ata, atb)
    if coef is None:
        return None
    sq = 0.0
    for row, y in zip(rows, ys):
        pred = sum(c * v for c, v in zip(coef, row))
        d = pred - y
        sq += d * d
    rmse = math.sqrt(sq / len(xs))
    scale = max(1.0, max(abs(y) for y in ys))
    return coef, rmse, rmse / scale


def eval_fit(kind, coef, x):
    if kind == "O(1)":
        return coef[0]
    if kind == "O(log N)":
        return coef[0] + coef[1] * math.log2(max(1.0, x))
    if kind == "O(N)":
        return coef[0] + coef[1] * x
    if kind == "O(N log N)":
        return coef[0] + coef[1] * x * math.log2(max(1.0, x))
    if kind == "O(N^2)":
        return coef[0] + coef[1] * x + coef[2] * x * x
    if kind == "O(N^3)":
        return coef[0] + coef[1] * x + coef[2] * x * x + coef[3] * x * x * x
    if kind == "O(2^N)":
        return coef[0] + coef[1] * (2.0 ** min(x, 60.0))
    return float("nan")


def classify_series(ns, vals, unbounded_flags):
    if any(unbounded_flags):
        return {"class": "UNBOUNDED", "superlinear": True, "coef": [], "nrmse": 0.0}
    pts = [(float(n), float(v)) for n, v in zip(ns, vals) if v is not None]
    if len(pts) < 2:
        c0 = pts[0][1] if pts else 0.0
        return {"class": "O(1)", "superlinear": False, "coef": [c0], "nrmse": 0.0}
    xs = [p[0] for p in pts]
    ys = [p[1] for p in pts]
    if max(ys) - min(ys) <= 1e-9:
        return {"class": "O(1)", "superlinear": False, "coef": [ys[0]], "nrmse": 0.0}

    m = len(xs)
    f_const = fit_ols(xs, ys, lambda x: [1.0])
    f_log = fit_ols(xs, ys, lambda x: [1.0, math.log2(max(1.0, x))])
    f_lin = fit_ols(xs, ys, lambda x: [1.0, x])
    f_nlog = fit_ols(xs, ys, lambda x: [1.0, x * math.log2(max(1.0, x))])
    f_exp = fit_ols(xs, ys, lambda x: [1.0, 2.0 ** min(x, 60.0)])
    f_quad = fit_ols(xs, ys, lambda x: [1.0, x, x * x]) if m >= 4 else None
    f_cubic = fit_ols(xs, ys, lambda x: [1.0, x, x * x, x * x * x]) if m >= 5 else None
    convex = m >= 3 and ((ys[-1] - ys[-2]) / max(1e-9, xs[-1] - xs[-2]) > (ys[1] - ys[0]) / max(1e-9, xs[1] - xs[0]) + 1e-9)

    cands2 = []
    if f_log and f_log[0][1] > 1e-9:
        cands2.append(("O(log N)", f_log))
    if f_lin and f_lin[0][1] > 1e-9:
        cands2.append(("O(N)", f_lin))
    if f_nlog and f_nlog[0][1] > 1e-9 and convex:
        cands2.append(("O(N log N)", f_nlog))
    if f_exp and f_exp[0][1] > 1e-9 and convex:
        cands2.append(("O(2^N)", f_exp))

    best_name, best_fit = ("O(1)", f_const)
    if cands2:
        cands2.sort(key=lambda it: it[1][2])
        best_name, best_fit = cands2[0]
        if f_lin and f_lin[0][1] > 1e-9 and f_lin[2] <= 1e-6:
            best_name, best_fit = "O(N)", f_lin

    if f_quad and convex and f_quad[0][2] > 1e-9:
        if best_fit[2] > 1e-4 and (f_quad[2] < 0.25 * best_fit[2] or f_quad[2] < 1e-6):
            best_name, best_fit = "O(N^2)", f_quad

    if f_cubic and convex and f_cubic[0][3] > 1e-9:
        if best_fit[2] > 1e-4 and (f_cubic[2] < 0.25 * best_fit[2] or f_cubic[2] < 1e-6):
            best_name, best_fit = "O(N^3)", f_cubic

    if f_exp and convex and f_exp[0][1] > 1e-9 and m >= 4 and f_exp[2] < best_fit[2] * 0.25:
        best_name, best_fit = "O(2^N)", f_exp

    return {
        "class": best_name,
        "superlinear": best_name in ("O(N log N)", "O(N^2)", "O(N^3)", "O(2^N)"),
        "coef": [round(c, 9) for c in best_fit[0]],
        "nrmse": round(best_fit[2], 9),
    }


def rewrite_cfg(text, assigns):
    lines = text.splitlines()
    done = set()
    out = []
    for ln in lines:
        m = re.match(r'^(\s*)([A-Za-z_][A-Za-z0-9_]*)(\s*=\s*)(.*)$', ln)
        if m and m.group(2) in assigns:
            k = m.group(2)
            out.append(f"{m.group(1)}{k}{m.group(3)}{assigns[k]}")
            done.add(k)
        else:
            out.append(ln)
    missing = [k for k in assigns if k not in done]
    if missing:
        out.append("CONSTANTS")
        for k in missing:
            out.append(f"  {k} = {assigns[k]}")
    return "\n".join(out) + "\n"


def parse_sweep_points(args):
    points = []
    if args.configs:
        for tok in args.configs.split(","):
            tok = tok.strip()
            if not tok:
                continue
            if ":" not in tok:
                raise ValueError(f"expected N:cfg in --configs, got {tok}")
            ns, cfg = tok.split(":", 1)
            points.append({"n": float(ns), "label": ns, "cfg": cfg, "assigns": {}})
        return points

    if not args.base_cfg:
        raise ValueError("need either --configs or --base-cfg with --sweep / --sweep-set")
    sweeps = []
    if args.sweep:
        for item in args.sweep.split(";"):
            item = item.strip()
            if not item:
                continue
            k, vs = item.split("=", 1)
            vals = [v.strip() for v in vs.split(",") if v.strip()]
            sweeps.append((k.strip(), vals, False))
    if args.sweep_set:
        for item in args.sweep_set.split(";"):
            item = item.strip()
            if not item:
                continue
            k, rest = item.split("=", 1)
            pfx, vs = rest.split(":", 1)
            vals = [int(v.strip()) for v in vs.split(",") if v.strip()]
            sets = ["{" + ", ".join(f"{pfx}{i}" for i in range(1, v + 1)) + "}" for v in vals]
            sweeps.append((k.strip(), list(zip(vals, sets)), True))
    if not sweeps:
        raise ValueError("need --sweep or --sweep-set with --base-cfg")
    count = len(sweeps[0][1])
    for k, vs, _ in sweeps:
        if len(vs) != count:
            raise ValueError(f"sweep {k} length {len(vs)} != {count}")
    explicit_ns = [float(x.strip()) for x in args.n_values.split(",")] if args.n_values else None
    if explicit_ns and len(explicit_ns) != count:
        raise ValueError("--n-values length mismatch")
    for idx in range(count):
        assigns = {}
        nval = None
        for k, vs, is_set in sweeps:
            if is_set:
                num, sval = vs[idx]
                assigns[k] = sval
                if nval is None:
                    nval = float(num)
            else:
                assigns[k] = vs[idx]
                if nval is None:
                    nval = float(vs[idx])
        if explicit_ns:
            nval = explicit_ns[idx]
        lbl = str(int(nval)) if nval == int(nval) else str(nval)
        points.append({"n": nval, "label": lbl, "cfg": None, "assigns": assigns})
    return points


def extract_series(data):
    out = {}
    for x in data.get("state_max", []):
        out[f"state:{x['name']}"] = (x.get("max"), False)
    for x in data.get("action_max", []):
        out[f"action:{x['name']}"] = (x.get("max"), False)
        for pa in x.get("per_action", []):
            out[f"action:{x['name']}@{pa['action']}"] = (pa.get("max"), False)
    g = data.get("graph", {})
    if "burst" in g:
        b = g["burst"]
        out[f"burst:{b['metric']}:{b['k']}"] = (b.get("max"), False)
    if "cycle" in g:
        c = g["cycle"]
        key = f"cycle:{c['metric']}/{c['cost_metric']}" if c.get("cost_metric") else f"cycle:{c['metric']}"
        out[key] = (None if c.get("unbounded") else c.get("ratio"), bool(c.get("unbounded")))
    if "macro" in g:
        m = g["macro"]
        out[f"macro:{m['metric']}"] = (None if m.get("unbounded") else m.get("max"), bool(m.get("unbounded")))
    return out


def run_point(idx, pt, args, tlac_sh, workdir, base_cfg_text, threads_per_job):
    pdir = os.path.join(workdir, f"p{idx}")
    os.makedirs(pdir, exist_ok=True)
    if pt["cfg"] is not None:
        specdir = args.specdir
        cfg = pt["cfg"]
    else:
        specdir = os.path.join(pdir, "specs")
        os.makedirs(specdir, exist_ok=True)
        for fn in os.listdir(args.specdir):
            src = os.path.join(args.specdir, fn)
            if os.path.isfile(src) and fn.endswith(".tla"):
                os.symlink(os.path.abspath(src), os.path.join(specdir, fn))
        cfg = f"sweep_{idx}"
        with open(os.path.join(specdir, cfg + ".cfg"), "w") as f:
            f.write(rewrite_cfg(base_cfg_text, pt["assigns"]))

    jpath = os.path.join(pdir, "max.json")
    env = os.environ.copy()
    env["TLA_OUT"] = os.path.join(pdir, "out")
    env["TLAC_THREADS"] = str(threads_per_job)
    env["TLAC_MAX"] = args.max
    env["TLAC_MAX_JSON"] = jpath
    if args.topk:
        env["TLAC_MAX_TOPK"] = str(args.topk)
    if args.burst:
        env["TLAC_WORK_BURST"] = args.burst
    if args.cycle:
        env["TLAC_WORK_CYCLE"] = args.cycle
    if args.macro:
        env["TLAC_WORK_MACRO"] = args.macro
    if args.limit:
        env["TLAC_MAX_LIMIT"] = args.limit

    proc = subprocess.run(
        [tlac_sh, specdir, args.module, cfg, str(args.cap)],
        env=env,
        capture_output=True,
        text=True,
    )
    if proc.returncode not in (0, 12) or not os.path.isfile(jpath):
        raise RuntimeError(f"tlac failed at N={pt['label']} (rc={proc.returncode}): {proc.stdout}\n{proc.stderr}")
    with open(jpath) as f:
        data = json.load(f)
    return {
        "n": pt["n"],
        "label": pt["label"],
        "assigns": pt["assigns"],
        "rc": proc.returncode,
        "summary": proc.stdout.strip(),
        "distinct_states": data.get("distinct_states", 0),
        "generated_states": data.get("generated_states", 0),
        "series": extract_series(data),
        "raw": data,
    }


def parse_weights(spec):
    out = {}
    if not spec:
        return out
    for tok in spec.split(","):
        tok = tok.strip()
        if not tok:
            continue
        k, v = tok.split("=", 1)
        out[k.strip()] = float(v.strip())
    return out


def main():
    ap = argparse.ArgumentParser(description="Sweep TLA+ parameters with tlac and classify worst-case work scaling")
    ap.add_argument("specdir")
    ap.add_argument("module")
    ap.add_argument("--base-cfg")
    ap.add_argument("--configs")
    ap.add_argument("--sweep")
    ap.add_argument("--sweep-set")
    ap.add_argument("--n-values")
    ap.add_argument("--max", required=True)
    ap.add_argument("--burst")
    ap.add_argument("--cycle")
    ap.add_argument("--macro")
    ap.add_argument("--topk", type=int, default=1)
    ap.add_argument("--limit")
    ap.add_argument("--weights")
    ap.add_argument("--extrapolate", type=float)
    ap.add_argument("--budget-ms", type=float, default=600.0)
    ap.add_argument("--jobs", type=int, default=0)
    ap.add_argument("--cap", type=int, default=300)
    ap.add_argument("--out")
    ap.add_argument("--fail-on-superlinear", action="store_true")
    ap.add_argument("--fail-on-budget", action="store_true")
    args = ap.parse_args()

    repo = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    tlac_sh = os.path.join(repo, "tlac.sh")
    points = parse_sweep_points(args)
    base_cfg_text = None
    if args.base_cfg:
        cp = args.base_cfg if os.path.isfile(args.base_cfg) else os.path.join(args.specdir, args.base_cfg + ("" if args.base_cfg.endswith(".cfg") else ".cfg"))
        with open(cp) as f:
            base_cfg_text = f.read()

    ncpu = os.cpu_count() or 1
    jobs = args.jobs if args.jobs > 0 else min(len(points), max(1, ncpu // 2), 4)
    tpj = max(1, ncpu // max(1, jobs))

    with tempfile.TemporaryDirectory(prefix="tlac_scale_") as wd:
        results = [None] * len(points)
        with concurrent.futures.ThreadPoolExecutor(max_workers=jobs) as ex:
            futs = {ex.submit(run_point, i, pt, args, tlac_sh, wd, base_cfg_text, tpj): i for i, pt in enumerate(points)}
            for fut in concurrent.futures.as_completed(futs):
                i = futs[fut]
                results[i] = fut.result()

    ns = [r["n"] for r in results]
    labels = [r["label"] for r in results]
    all_keys = []
    seen = set()
    for r in results:
        for k in r["series"]:
            if k not in seen:
                seen.add(k)
                all_keys.append(k)

    fits = {}
    for k in all_keys:
        vals = [r["series"].get(k, (None, False))[0] for r in results]
        unbs = [r["series"].get(k, (None, False))[1] for r in results]
        fit = classify_series(ns, vals, unbs)
        ext_val = None
        if args.extrapolate is not None:
            ext_val = None if fit["class"] == "UNBOUNDED" else eval_fit(fit["class"], fit["coef"], args.extrapolate)
        fits[k] = {
            "values": vals,
            "unbounded": unbs,
            "class": fit["class"],
            "superlinear": fit["superlinear"],
            "coef": fit["coef"],
            "nrmse": fit["nrmse"],
            "extrapolated": ext_val,
        }

    weights = parse_weights(args.weights)
    envelope = None
    if weights and args.extrapolate is not None:
        comps = {}
        tot_ms = 0.0
        unb = False
        for k, w in weights.items():
            if k not in fits:
                raise KeyError(f"weight key {k} not found in metrics: {sorted(fits.keys())}")
            f = fits[k]
            if f["class"] == "UNBOUNDED":
                unb = True
                comps[k] = {"weight_ms": w, "pred_work": None, "pred_ms": None, "unbounded": True}
            else:
                pw = max(0.0, f["extrapolated"])
                pm = pw * w
                tot_ms += pm
                comps[k] = {"weight_ms": w, "pred_work": pw, "pred_ms": pm, "unbounded": False}
        envelope = {
            "target_n": args.extrapolate,
            "budget_ms": args.budget_ms,
            "unbounded": unb,
            "predicted_ms": None if unb else tot_ms,
            "exceeds_budget": unb or tot_ms > args.budget_ms,
            "components": comps,
        }

    mw = max([24] + [len(k) for k in all_keys])
    hdr = f"{'metric':<{mw}s} " + " ".join(f"{'N=' + lb:>9s}" for lb in labels) + f" {'class':>10s}"
    if args.extrapolate is not None:
        hdr += f" {'@N=' + str(int(args.extrapolate) if args.extrapolate == int(args.extrapolate) else args.extrapolate):>12s}"
    print(hdr)
    print("-" * len(hdr))
    for k in all_keys:
        f = fits[k]
        cells = []
        for v, u in zip(f["values"], f["unbounded"]):
            if u:
                cells.append(f"{'UNBOUNDED':>9s}")
            elif v is None:
                cells.append(f"{'-':>9s}")
            elif isinstance(v, float) and v != int(v):
                cells.append(f"{v:9.3f}")
            else:
                cells.append(f"{int(v):9d}")
        flag = "!" if f["superlinear"] else " "
        line = f"{k:<{mw}s} " + " ".join(cells) + f" {f['class'] + flag:>10s}"
        if args.extrapolate is not None:
            ev = "UNBOUNDED" if f["class"] == "UNBOUNDED" else f"{f['extrapolated']:.1f}"
            line += f" {ev:>12s}"
        print(line)

    if envelope is not None:
        pms = "UNBOUNDED" if envelope["unbounded"] else f"{envelope['predicted_ms']:.2f} ms"
        st = "EXCEEDS BUDGET" if envelope["exceeds_budget"] else "WITHIN BUDGET"
        print(f"\nLatency envelope @N={envelope['target_n']:g}: {pms} vs {envelope['budget_ms']:.2f} ms budget -> {st}")

    report = {
        "specdir": os.path.abspath(args.specdir),
        "module": args.module,
        "points": [{"n": r["n"], "label": r["label"], "assigns": r["assigns"], "distinct_states": r["distinct_states"], "generated_states": r["generated_states"]} for r in results],
        "metrics": fits,
        "envelope": envelope,
        "runs": [r["raw"] for r in results],
    }
    if args.out:
        with open(args.out, "w") as f:
            json.dump(report, f, indent=2)

    if args.fail_on_superlinear and any(f["superlinear"] for f in fits.values()):
        sys.exit(12)
    if args.fail_on_budget and envelope is not None and envelope["exceeds_budget"]:
        sys.exit(12)


if __name__ == "__main__":
    main()
