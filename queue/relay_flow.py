"""Typed transfer lifecycle shared by the relay planner, dispatcher and CLI."""
import json
import shlex
from dataclasses import dataclass
from enum import Enum
from typing import Any, NamedTuple

import proto

Row = dict[str, Any]


@dataclass(frozen=True)
class Placement:
    """One copy at an already selected executor and task key."""
    claim_token: str
    staged: float

    @classmethod
    def of(cls, row):
        return cls(row.get("claim_token"), row.get("staged"))

    def valid(self):
        return isinstance(self.claim_token, str) and bool(self.claim_token) and proto.valid_stamp(self.staged)

    def matches(self, row):
        return proto.same_claim(row, self.claim_token) and proto.same_stamp(row.get("staged"), self.staged)


@dataclass(frozen=True)
class ExecutorSubmission:
    placement: Placement
    remote_added: float

    def matches(self, row):
        """The placement it names, either still to accept (first acceptance) or accepted with exactly this entry time."""
        if not self.placement.matches(row):
            return False
        if row.get("accepted") is True:
            return proto.same_stamp(row.get("remote_added"), self.remote_added)
        return row.get("accepted") is False and row.get("remote_added") is None


@dataclass(frozen=True)
class ProgressID(ExecutorSubmission):
    """Hub entry, assignment, staged copy and executor entry. Only Hub times share a clock."""
    added: float

    def valid(self):
        return (self.placement.valid() and proto.valid_stamp(self.remote_added)
                and proto.valid_stamp(self.added) and self.added <= self.placement.staged)

    def current(self, task, observed):
        return (self.placement.staged <= observed and proto.same_submission(task, self.added)
                and proto.same_claim(task, self.placement.claim_token))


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
            mode = parser.add_mutually_exclusive_group(required=True)
            mode.add_argument("--nice", type=int)
            mode.add_argument("--verify-only", action="store_true")
            mode.add_argument("--repair", nargs=2, type=float, metavar=("ADDED", "INPUT_SINCE"))
            parser.add_argument("--env-pins", type=json.loads)
        parser.add_argument("--token")
        if self.verb == "fetch":
            parser.add_argument("--placement")
            parser.add_argument("--partial")

    def command(self, site, key, action):
        arg = shlex.quote(key)
        suffix = ""
        if self.op == "restage":
            added, since = action["idle"]
            suffix = f" --repair {float(added)} {float(since)}"
        elif self.op == "stage":
            suffix = " --verify-only" if action.get("verify") else f" --nice {int(action['nice'])}"
            if action.get("env_pins"):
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


def partial_return(state, generation):
    """The placement's synced_failure receipt for one partial return: a capacity hold (state None, generation its stop record)
    or a failed or stopped copy of mounted outputs."""
    return f"return-{generation}" if state is None else f"{state}-{generation}"


def failed(job):
    return job is not None and job["state"] in ("failed", "stopped")


def _transfers(rows):
    """Lost processes neither consume retry budget nor supersede earlier evidence."""
    for job in rows:
        step, key = job.get("step"), job.get("key")
        if step in proto.TASK_TRANSFER_STEPS and key and job["state"] != "lost":
            yield (step, key, job.get("to"), job.get("claim_token"), job.get("placement")), job


def retry_records(rows):
    """Keep failures for each current transfer, including while its next attempt runs."""
    latest, count, keep = {}, {}, set()
    for generation, job in _transfers(reversed(rows)):
        step, key, site, token, placement = generation
        # Normal publication, partial sync and orphan recovery have separate histories.
        channel = step, key, site, placement is not None, token is not None
        current, state = latest.setdefault(channel, (generation, job["state"]))
        if current != generation or state == "done" or not failed(job):
            continue
        n = count.get(channel, 0)
        if n <= len(proto.XFER_WAITS):
            keep.add(job["id"])
            count[channel] = n + 1
    return keep


class History:
    """Index Hub jobs (oldest first) by transfer identity, for one site or the current assignments."""

    def __init__(self, rows, queue, site=None, code=0):
        self.io: dict[tuple, list[Row]] = {}
        self.staging = set()
        self.code = code
        for (step, key, target, token, placement), job in _transfers(rows):
            task = queue.get(key) or {}
            owner = site or task.get("assigned")
            if not owner or target != owner:
                continue
            if step == STAGE.step and job["state"] == "running":
                self.staging.add(key)
            if token == task.get("claim_token"):
                self.io.setdefault((step, key, placement), []).append(job)

    def recent(self, op: Transfer, key, since, placement=None):
        # Only the executor's missing-input timestamp can differ from the Hub clock.
        start = since - 60 if op == RESTAGE else since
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
        count = sum(failed(j) and j["started"] >= self.code for j in self.recent(op, key, since, placement))
        if latest["state"] == "stopped" or count > len(waits):
            return Phase.STUCK, latest
        if not count:
            return Phase.START, latest
        due = latest["ended"] + waits[count - 1]
        return (Phase.START if now >= due else Phase.WAIT), latest
