"""Test recipe toy: same shape as a training recipe in a real domain plugin (params, result dir, done marker, progress, fetch,
archive, pick, verify, trained); the command is testdata/bin/toy_train.sh. Fields in queue/schema.py's RECIPE_FIELDS.
  pick_toy         training: the files of prepared/<ds>/ this run needs (the dir stays the view)
  check_toy        training fetch: the validation set (check/) matches the part's val split
  check_toy_infer  inference fetch (testdata/bin/infer_task.sh; inputs listed by the step's inputs_cmd): outputs match MANIFEST"""
import json
import os
import re

from taskq_api import REQUIRED, RelayError, listed_inputs, rel, sha256
QR = rel("queue")  # scheduler code's queue/ under the repo root (scripts/taskq/queue when embedded, queue in a standalone checkout)

RECIPES = {
    "toy": dict(
        params=dict(ds=REQUIRED, frag=REQUIRED, variant="V_save", plan="PlanM", cfg="full", env="base",
                    code=QR + "/testdata/code", model="{ds}/{variant}__{plan}__{cfg}"),
        override=["vars", "metrics"],  # the experiment table's params and the smoke definition set these too
        key="{ds}/{variant}/{frag}",
        env="{env}",
        cmd="bash " + QR + "/testdata/bin/toy_train.sh {ds} {cfg} {frag} {plan} {variant}",
        vars=dict(DEMO_RAW="{data}/raw", DEMO_PREPARED="{data}/prepared", DEMO_RESULTS="{data}/results", DEMO_CODE="{repo}/{code}"),
        out="results/{model}/frag_{frag}",
        done=["check/summary.json", "final.ckpt"],
        log="train_log_*.txt",
        progress="toy_log",
        resume=["latest.ckpt", "final.ckpt"],
        res=dict(gpus=1, local_inputs=1),
        info="toy_debug",
        metrics={},
        inputs=["prepared/{ds}"],
        fetch=dict(exclude=["latest.ckpt"], extra=["*.json"]),
        archive=True,
        pick="toy",
        verify="toy",
        trained=[": Epoch time:"],
    ),
}


def _jload(p):
    with open(p) as f:
        return json.load(f)


def _data_identifier(plans, config):
    c, seen = plans["configurations"].get(config), set()
    while c is not None and "data_identifier" not in c:
        parent = c.get("inherits_from")
        if parent is None or parent in seen:
            break
        seen.add(parent)
        c = plans["configurations"].get(parent)
    if c is None or "data_identifier" not in c:
        raise RelayError(f"no data_identifier for {config} in plans")
    return c["data_identifier"]


def _case_of(name, suffixes, known):
    hits = [name[:-len(s)] for s in suffixes if name.endswith(s) and name[:-len(s)] in known]
    if len(hits) != 1:
        raise RelayError(f"cannot tell which case file {name} belongs to")
    return hits[0]


def pick_toy(spec, root):
    """The files of prepared/<ds>/ this run needs: its splits' cases, their prepared files and the plans and dataset files."""
    n = spec["names"]
    base = f"prepared/{n['ds']}"
    pre = os.path.join(root, base)
    dsj = _jload(os.path.join(pre, "dataset.json"))
    plans = _jload(os.path.join(pre, n["plan"] + ".json"))
    splits = _jload(os.path.join(pre, "splits_final.json"))
    ending = dsj.get("file_ending", ".dat")
    in_splits = {c for s in splits for k in ("train", "val") for c in s[k]}
    gts = sorted(os.listdir(os.path.join(pre, "gt")))
    in_gt = {g[:-len(ending)] for g in gts if g.endswith(ending)}
    if not in_splits <= in_gt or len(in_gt) != len(gts):
        raise RelayError(f"{n['ds']}: splits_final.json and gt cases disagree"
                         f" ({len(in_splits - in_gt)} only in splits, {len(gts) - len(in_gt)} other files in gt)")
    di = _data_identifier(plans, n["cfg"])
    rels = [f"gt/{c}{ending}" for c in sorted(in_splits)]
    for f in sorted(os.listdir(os.path.join(pre, di))):
        if _case_of(f, ("_lab.bin", ".bin", ".meta"), in_gt) in in_splits:
            rels.append(f"{di}/{f}")
    rels += ["dataset.json", n["plan"] + ".json", "splits_final.json", "fingerprint.json"]
    return [f"{base}/{r}" for r in rels]


def check_toy(spec, src, root):
    """Validation cases = this part's val in splits, with the same count in summary.json."""
    n = spec["names"]
    pre = os.path.join(root, "prepared", n["ds"])
    want = set(_jload(os.path.join(pre, "splits_final.json"))[int(n["frag"])]["val"])
    ending = _jload(os.path.join(pre, "dataset.json")).get("file_ending", ".dat")
    vdir = os.path.join(src, spec["out"], "check")
    got = {f[:-len(ending)] for f in os.listdir(vdir) if f.endswith(ending)} if os.path.isdir(vdir) else set()
    summ = os.path.join(vdir, "summary.json")
    npc = len(_jload(summ).get("metric_per_case", [])) if os.path.exists(summ) else -1
    if got != want or npc != len(want):
        miss, extra = sorted(want - got), sorted(got - want)
        raise RelayError(f"{spec['key']}'s validation set does not match: missing {len(miss)} cases {miss[:5]}, extra {len(extra)} cases {extra[:5]}, "
                         f"{npc} in summary.json (expected {len(want)})")


IN_RE = re.compile(r"^(.+)_\d{4}\.dat$")  # inference input: <case>_<channel>.dat


def _cases(names, ext):
    return {f[:-len(ext)] for f in names if f.endswith(ext)}


def check_toy_infer(spec, src, root):
    """Each test set's outputs, probabilities and .meta cover the same cases, matching one input dir on the store, and counts
    agree with MANIFEST; checkpoint hashes in MANIFEST match those on the store (sha256)."""
    key, sdir = spec["key"], os.path.join(src, spec["out"])
    if not os.path.isfile(os.path.join(sdir, "MANIFEST.json")):
        raise RelayError(f"{key}'s results have no MANIFEST.json")
    ins = listed_inputs(spec, root)
    dirs = [d for d in ins if os.path.isdir(os.path.join(root, d))]
    free = [{m.group(1) for m in map(IN_RE.match, os.listdir(os.path.join(root, d))) if m} for d in dirs]
    man = _jload(os.path.join(sdir, "MANIFEST.json"))
    sets = sorted(d for d in os.listdir(sdir) if os.path.isdir(os.path.join(sdir, d)))
    if sorted(man.get("cohorts") or {}) != sets:
        raise RelayError(f"{key}: MANIFEST test sets {sorted(man.get('cohorts') or {})} differ from dirs {sets}")
    for c in sets:
        fs = os.listdir(os.path.join(sdir, c))
        outs, probs, metas = _cases(fs, ".out"), _cases(fs, ".prob"), _cases(fs, ".meta")
        other = [f for f in fs if not f.endswith((".out", ".prob", ".meta")) and f not in ("dataset.json", "plans.json", "args.json")]
        if other or any(f.endswith(".tmp.prob") for f in fs):
            raise RelayError(f"{key}'s {c} has unrecognised files: {sorted(other or [f for f in fs if f.endswith('.tmp.prob')])[:5]}")
        v = man["cohorts"][c]
        hit = next((i for i, cs in enumerate(free) if cs == outs), None)
        if hit is None or probs != outs or metas != outs or v.get("n_outputs") != len(outs) or v.get("n_probs") != len(probs):
            raise RelayError(f"{key}'s {c} does not match: outputs {len(outs)}, probabilities {len(probs)}, meta {len(metas)}, "
                             f"MANIFEST says {v.get('n_outputs')} / {v.get('n_probs')}, "
                             f"{'matches an input on the store' if hit is not None else 'no input dir on the store has exactly these cases'}")
        free.pop(hit)
    if free:
        raise RelayError(f"{key}: {len(free)} input dirs on the store have no matching output")
    cks = [r for r in ins if os.path.basename(r) == "final.ckpt"]
    want = [sha256(os.path.join(root, r)) for r in cks]
    sent = [x.get("sha256") for x in man.get("checkpoints") or []]
    if sorted(sent) != sorted(want):
        raise RelayError(f"{key}: the checkpoints used for inference there differ from {cks} on the store")


VERIFY = {"toy": check_toy, "toy_infer": check_toy_infer}
PICK = {"toy": pick_toy}
