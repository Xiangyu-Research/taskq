"""Static routing, explicit moves and worker drains must agree before assigning a task."""
import os
from unittest.mock import patch

from testdata import fixture

fixture.use()
os.environ["HOME"] = fixture.tmpdir()
import intents  # noqa: E402
import refill as R  # noqa: E402
import switches  # noqa: E402
from testdata.sample import step  # noqa: E402

ok = fixture.ok
site = "site-slurm2"
ws = R.proto.WS_ENV_PREFIX + "a" * R.proto.WS_ENV_HASH
drain = {("drain", site + "/gpu"): dict(why="maintenance", until=None)}

with patch.object(R.EV, "base_of", return_value="base"), patch.object(switches, "_active", return_value=drain):
    memo = {}
    for reason, fields in [
        ("worker", dict(device="cpu")),
        ("worker", dict(res=dict(mem="100T"))),
        ("env", dict(env=["base", "alt"])),
        ("env", dict(env=ws)),
    ]:
        args = dict(key="a/1", cmd="true", env="base", out="a/1", done="DONE")
        sp = step({**args, **fields})
        workers, rejected = R.static_options(sp, memo)
        why = rejected[site]
        move = intents._target(dict(key=sp["key"], spec=sp), site, False)
        blocked = switches.assignment_block(None, site, sp)
        ok(f"{fields}: move and assignment with a worker drain preserve the scheduler's rejection",
           site not in workers and why.kind == reason and str(why) in (move or "") and str(why) in (blocked or ""),
           (workers, why, move, blocked))
    ok("matching workers drained", "maintenance" in switches.assignment_block(None, site, dict(device="gpu", env="base")))
    with patch.dict(R.M.MACHINES, clear=True):
        ok("a stale worker drain cannot admit work on a removed executor",
           "no such executor" in switches.assignment_block(None, site, dict(device="gpu", env="base")))
fixture.finish()
