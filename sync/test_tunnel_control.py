#!/usr/bin/env python3
"""Exercise quoted remote workdir operations via a local bash double, no network."""
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
from types import SimpleNamespace
from unittest.mock import patch

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "queue" / "testdata"))
import fixture  # noqa: E402

fixture.use()
import tunnel as T  # noqa: E402

SOURCE = r"""import json, pathlib, sys, time
print('at fixture: upload', flush=True)
end = time.monotonic() + 5
while not pathlib.Path('fixture-go').exists() and time.monotonic() < end:
    time.sleep(.03)
plan=json.loads(pathlib.Path(sys.argv[2]).read_text())
name='results.v2.jsonl' if plan.get('receipt_format') == 2 else 'results.tsv'
pathlib.Path(name).write_text(''.join(json.dumps([item[0], 'a' * 32]) + '\n' for item in plan['files']))
"""


def main():
    with tempfile.TemporaryDirectory(prefix="taskq-local-paths-") as tmp:
        root = Path(tmp) / "build team's 结果"
        m = SimpleNamespace(machine=lambda _: {"root": str(root)})
        sibling = root / "tmp" / "keep-me"
        sibling.mkdir(parents=True)
        record = sibling / "note.txt"
        record.write_text("unrelated fixture data")
        serve = SimpleNamespace(ensure=lambda: None, poll=lambda: None, moved=0, last=time.time())
        fail_setup = [False]
        observed = []

        def ssh(name, cmd, check=True, input=None, timeout=5):
            if fail_setup[0] and cmd.startswith("cat > ") and "plan.json" in cmd:
                raise RuntimeError("fixture stopped before launch")
            r = subprocess.run(["bash", "-c", cmd], input=input, capture_output=True,
                               text=True, env=dict(os.environ, HOME=tmp), timeout=timeout)
            if r.returncode and check:
                raise RuntimeError(r.stderr)
            text = "ordinary login banner\n" + r.stdout
            if T.STATUS_MARK in text:
                observed.append(T.transfer_state(text)[0])
                if observed[-1] == "run":
                    for current in sibling.parent.iterdir():
                        if current != sibling:
                            (current / "fixture-go").touch()
            return text

        with (patch.object(T, "ssh", ssh), patch.object(T, "machines", return_value=m),
              patch.object(T, "_SOURCE", SOURCE), patch.object(T, "POLL", .04), patch.object(T, "transfer_event")):
            files = [["report with tab\t and section 分.txt", 10], ["ordinary-file.txt", 3]]
            reply = T.run_remote("fixture", "_fetch", {"files": files}, serve, 13)
            assert reply == {row[0]: "a" * 32 for row in files} and "run" in observed and observed[-1] == "done", (reply, observed)
            assert list(sibling.parent.iterdir()) == [sibling] and record.read_text() == "unrelated fixture data"
            fixture.passed("a normal transfer survives an apostrophe, spaces and Unicode in its root and login banners")
            fail_setup[0] = True
            try:
                T.run_remote("fixture", "_fetch", {}, serve, 10)
            except RuntimeError as e:
                assert "fixture stopped" in str(e)
            else:
                raise AssertionError("expected failed pre-launch setup")
            assert list(sibling.parent.iterdir()) == [sibling] and record.read_text() == "unrelated fixture data"
            fixture.passed("failure while staging reclaims only the allocated workdir, not its neighbour")
            try:
                T.control_reply(T.CONTROL_MARK + "{}\n" + T.CONTROL_MARK + "{}\n")
            except RuntimeError:
                pass
            else:
                raise AssertionError("duplicate frames must not authorize cleanup")
            fixture.passed("ambiguous framing does not produce a verified control result")
            for invalid in ([["not-planned", "="]], [["ordinary-file.txt", "="], ["ordinary-file.txt", "="]]):
                try:
                    T.receipt_rows(invalid, files)
                except RuntimeError:
                    pass
                else:
                    raise AssertionError("unexpected or repeated transfer acknowledgement")
            fixture.passed("structured receipts round-trip exact names and reject unknown or repeated acknowledgements")


if __name__ == "__main__":
    main()
