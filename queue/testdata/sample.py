"""Frozen workspace rows for isolated transport and worker tests."""
import json
import os
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(HERE))
import spec as S  # noqa: E402


def parse_kv(args):
    out = {}
    for a in args:
        if "=" not in a:
            raise ValueError(f"a param must be written k=v: {a}")
        k, v = a.split("=", 1)
        out[k] = v
        if v[:1] in ("[", "{"):
            try:
                out[k] = json.loads(v)
            except ValueError:
                pass
    return out


def step(params):
    p = dict(ws=os.path.join(os.getenv("TASKQ_DATA", "/fixture"), params["out"]), n="1", step="1", mounted=dict(virtual=False, mounts=[]))
    p.update(params)
    s = dict(device="gpu", inputs=[], vars={}, res={}, step=None, fetch={"exclude": [], "extra": []},
             progress=None, log=None, info=None, metrics={}, trained=[], quiet_min=None, out_gb=None)
    for k, v in params.items():
        if k in ("step", "n", "name", "label", "mounted"):
            continue
        if k not in s and k not in ("key", "env", "out", "cmd", "done", "ws"):
            raise S.SpecError(f"unexpected fixture field {k}")
        s[k] = v
    s.update(ws=p["ws"], exp=None, recipe="ws", params=p)
    return S.from_sent(s)


def row(params, order=1, nice=0):
    sp = step(params)
    return dict(key=sp["key"], exp=None, order=order, nice=nice, recipe="ws",
                params=sp["params"], spec=S.sendable(sp))


def enqueue(key, nice=2, **kw):
    import taskq
    params = dict(key=key, cmd="true", env="base", out=key, done="DONE")
    sp = step(dict(params, **kw))
    rc, messages, errors = taskq.add_tasks([dict(nice=nice, spec=sp)])
    assert not rc and not errors, (messages, errors)
    return key


def submit(count=5, nice=50, steps=1):
    import pipeline
    import taskq
    import tempfile
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        for i in range(count):
            workdir = root / f"run-{i}"
            workdir.mkdir()
            (workdir / "pipeline.toml").write_text('[[step]]\ncommand = "true"\nenv = "base"\n[step.resources]\ngpu = true\n' * steps)
        rc = pipeline.execute(pipeline.parse(["--nice", str(nice), str(root)]))
        assert rc == 0
    return [t["key"] for t in taskq.read_tasks()]


if __name__ == "__main__":
    mode = sys.argv[1]
    if mode == "submit":
        submit()
    else:
        try:
            obj = S.sendable(step(parse_kv(sys.argv[2:])))
        except (ValueError, KeyError):
            sys.exit(2)
        if mode == "spec":
            print(json.dumps(obj))
        elif mode == "run":
            os.execvp("bash", ["bash", str(HERE / "run_task.sh"), "--spec", json.dumps(obj)])
        else:
            raise ValueError(mode)


def frozen(key, **kw):
    return dict(version=1, store=step(dict(dict(key=key, cmd="true", env="base", out=key, done="DONE"), **kw)))
