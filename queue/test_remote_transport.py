#!/usr/bin/env python3
"""Use only local subprocesses to check diagnostics and exact protocol decoding."""
import json
import sys
from unittest.mock import patch

from testdata import fixture

fixture.use()
import common as C  # noqa: E402
import proto as P  # noqa: E402
import relay_remote as R  # noqa: E402


def main():
    expected = {"ok": True, "display": "结果�"}
    frame = P.JSON_MARK + json.dumps(expected) + "\n"
    cmd = [sys.executable, "-c", "import sys; sys.stdout.write(sys.argv[1]); sys.stderr.buffer.write(bytes([255])+b' text\\n')", frame]
    seen = []
    for command in (lambda: C.run(cmd), lambda: R.run_lines(cmd, "", 3, seen.append)):
        rc, out, err = command()
        assert rc == 0 and R.operation_reply(out) == expected and "� text" in err, (rc, out, err)
    assert seen and "� text" in seen[0]
    fixture.passed("mixed diagnostic bytes cannot discard a valid escaped UTF-8 reply or its exit status")
    for malformed in (P.JSON_MARK + '{"msg":"�"}', frame + frame, "ordinary output"):
        with (patch.object(R, "code_dir", return_value="/fixture"), patch.object(R, "prefix", return_value=""),
              patch.object(R, "site_argv", return_value=[]), patch.object(R, "conf", return_value=dict(label="fixture")),
              patch.object(C, "run", return_value=(0, malformed, ""))):
            try:
                R.op("fixture", "status")
            except RuntimeError as e:
                assert "invalid operation reply; outcome unknown" in str(e), e
            else:
                raise AssertionError("malformed reply cannot confirm a completed operation")
    fixture.passed("a missing, lossy or ambiguous operation frame is not classified as a timeout or success")
    rc, _, err = C.run(["/fixture/no-such-command"])
    assert rc == 255 and "could not start" in err
    rc, _, err = C.run([sys.executable, "-c", "import time; time.sleep(2)"], timeout=.15)
    assert rc == P.EXIT["timeout"] and "timed out" in err
    fixture.passed("command startup failure and a real timeout are distinguished")
    rc, out, err = R.run_lines(cmd, "", 3, lambda _line: (_ for _ in ()).throw(ValueError("callback")))
    assert rc == 0 and R.operation_reply(out) == expected and "still collected" in err
    fixture.passed("a failed progress callback leaves the diagnostic stream draining and the result intact")


if __name__ == "__main__":
    main()
