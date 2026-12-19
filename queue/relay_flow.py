"""Typed transfer lifecycle shared by the relay planner, dispatcher and CLI."""
import json
import shlex
from enum import Enum
from typing import Any, NamedTuple

import proto

Row = dict[str, Any]


class Phase(Enum):
    START, WAIT, DONE, STUCK = range(4)


class Transfer(NamedTuple):
    op: str
    verb: str
    failure: str
    doing: str
    help: str = ""
    started: str = "started {doing} ({job})"

    @property
    def step(self):
        return "relay_" + self.verb

    @property
    def alert(self):
        return "relaystage" if self.verb == "stage" else "relayfetch"

    def arguments(self, parser):
        parser.add_argument("name")
        parser.add_argument("key")
        if self.verb == "stage":
            parser.add_argument("--nice", type=int)
            parser.add_argument("--no-add", action="store_true")
            parser.add_argument("--env-pins", type=json.loads)
        parser.add_argument("--token")
        if self.verb == "fetch":
            parser.add_argument("--placement")
            parser.add_argument("--partial")

    def command(self, site, key, action):
        arg = shlex.quote(key)
        suffix = " --no-add" if self.op == "restage" else f" --nice {int(action['nice'])}" if self.op == "stage" else ""
        if self.op == "stage" and action.get("env_pins"):
            suffix += " --env-pins " + shlex.quote(json.dumps(action["env_pins"], separators=(",", ":")))
        return f"{self.verb} {site} {arg}{suffix}"


STAGE = Transfer("stage", "stage", "staging {key} to {label}", "staging for {key} to {label}",
                 "stage inputs and add to the remote queue")
RESTAGE = Transfer("restage", STAGE.verb, "restaging missing inputs for {key} to {label}", "restage of missing inputs for {key} to {label}")
FETCH = Transfer("fetch", "fetch", "fetching {key} from {label}", "fetch of {key} from {label}",
                 "fetch a finished task, verify it and put it in the store data dir", "{key} is done on {label}; started its fetch ({job})")
TRANSFERS = {op.op: op for op in (STAGE, RESTAGE, FETCH)}

def task_transfer_job(job, key):
    """Use explicit transfer identity rather than guessing ownership from a shared key string."""
    return job.get("key") == key and job.get("step") in proto.TASK_TRANSFER_STEPS


def failed(job):
    return job is not None and job["state"] in ("failed", "stopped")


class History:
    """Index Hub jobs (oldest first) by transfer identity, for one site or the current assignments."""

    def __init__(self, rows, queue, site=None, code=0):
        self.io: dict[tuple, list[Row]] = {}
        self.staging = set()
        self.code = code
        for job in rows:
            step, key = job.get("step"), job.get("key")
            if step not in proto.TASK_TRANSFER_STEPS or not key or job.get("state") == "lost":
                continue
            task = queue.get(key) or {}
            owner = site or task.get("assigned")
            if not owner or job.get("to") != owner:
                continue
            if step == STAGE.step and job["state"] == "running":
                self.staging.add(key)
            if job.get("claim_token") == task.get("claim_token"):
                self.io.setdefault((step, key, job.get("placement")), []).append(job)

    def recent(self, op: Transfer, key, since, placement=None):
        # A normal fetch and its claim are both timestamped on the Hub. Only
        # executor observations (such as missing inputs) need clock skew tolerance.
        start = since if op == FETCH else since - 60
        return (j for j in reversed(self.io.get((op.step, key, placement), ())) if j["started"] >= start)

    def last(self, op: Transfer, key, since, placement=None) -> Row | None:
        return next(self.recent(op, key, since, placement), None)

    def status(self, op: Transfer, key, since, now, placement=None) -> tuple[Phase, Row | None]:
        latest = self.last(op, key, since, placement)
        if latest is None:
            return Phase.START, None
        if not failed(latest):
            return (Phase.DONE if latest["state"] == "done" else Phase.WAIT), latest
        waits = proto.XFER_WAITS
        count = sum(failed(j) for j in self.recent(op, key, max(since, self.code), placement))
        if latest["state"] == "stopped" or count > len(waits):
            return Phase.STUCK, latest
        due = latest["ended"] + waits[max(count, 1) - 1]
        return (Phase.START if now >= due else Phase.WAIT), latest
