#!/usr/bin/env python3
"""Normal shell entrypoint for a task staged against an immutable managed venv."""
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile

CORE = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(CORE / "queue" / "testdata"))
import fixture  # noqa: E402

fixture.use()
sys.path.insert(0, str(CORE / "queue"))
import proto  # noqa: E402


def main():
    with tempfile.TemporaryDirectory(prefix="taskq-env-launch-") as tmp:
        root = Path(tmp)
        config, data, envs, state = root / "config", root / "data", root / "envs", root / proto.ROOT["envs_ok"]
        for d in (config, data, envs, state):
            d.mkdir(parents=True)
        (config / "machines.py").write_text(
            f"MACHINES = {{'fixture': dict(hostname=r'.*', root={str(root)!r}, envs={{'demo': 'spec'}})}}\n"
        )
        env = dict(os.environ, TASKQ_CONFIG=str(config), TASKQ_MACHINE="fixture", TASKQ_DATA=str(data),
                   TASK_JOBTAG="pin-fixture", PYTHONDONTWRITEBYTECODE="1")
        expected, later = "a" * 64, "b" * 64
        for digest, label in ((expected, "staged"), (later, "other")):
            prefix = envs / ("demo-" + digest[:12])
            prefix.mkdir()
            (prefix / ".built").write_text(digest + "\n")
            (prefix / ".activate").write_text("export TASKQ_FIXTURE_PIN=" + label + "\n")
        active = envs / "demo"
        active.symlink_to("demo-" + later[:12])
        marker = state / "demo.ok"
        marker.write_text(later + "\n")
        argv = [sys.executable, str(CORE / "queue" / "testdata" / "sample.py"), "spec", "key=toy/pin",
                'cmd=printf %s "$TASKQ_FIXTURE_PIN" > {data}/toy/pin/active; touch {data}/toy/pin/DONE',
                "env=demo", "out=toy/pin", 'done=["DONE"]']
        spec = json.loads(subprocess.run(argv, env=env, capture_output=True, text=True, check=True).stdout)
        spec["env_pins"] = {"demo": expected}
        launch = ["bash", str(CORE / "queue" / "run_task.sh"), "--stdin"]
        inp = json.dumps(["--spec", json.dumps(spec)])

        def run(extra=None):
            return subprocess.run(launch, env=env | (extra or {}), input=inp, capture_output=True, text=True, timeout=20)

        output = data / "toy" / "pin" / "active"
        r = run()
        assert r.returncode == proto.EXIT["run_unreadable"] and not output.exists(), (r.stdout, r.stderr)
        fixture.passed("the worker entrypoint defers an old placement instead of starting the new environment")
        active.unlink()
        active.symlink_to("demo-" + expected[:12])
        marker.write_text(expected + "\n")
        r = run()
        assert r.returncode == 0 and output.read_text() == "staged", (r.stdout, r.stderr)
        fixture.passed("an ordinary rollback lets the existing placement run its original verified environment")

        # Between the two checks, a fixture-only wrapper changes the readiness marker as normal input work completes.
        (data / "toy" / "pin" / "DONE").unlink()
        output.unlink()
        test_input = data / "input"
        test_input.write_text("fixture\n")
        spec["inputs"] = ["input"]
        inp = json.dumps(["--spec", json.dumps(spec)])
        tools = root / "tools"
        tools.mkdir()
        python = tools / "python3"
        python.write_text(f"""#!/bin/bash
if [[ $1 == */inputs.py ]]; then
    printf '%s\n' '{later}' > '{marker}'
fi
exec '{sys.executable}' "$@"
""")
        python.chmod(0o700)
        r = run({"PATH": str(tools) + os.pathsep + env["PATH"]})
        assert r.returncode == proto.EXIT["run_unreadable"] and not output.exists(), (r.stdout, r.stderr)
        log = data / "logs" / "tasks" / "toy__pin__pin-fixture_part1.log"
        assert "changed while preparing inputs" in log.read_text()
        fixture.passed("a version change during ordinary input preparation is rechecked before launch")


if __name__ == "__main__":
    main()
