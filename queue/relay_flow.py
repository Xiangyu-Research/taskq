"""Typed transfer lifecycle shared by the relay planner, dispatcher and CLI."""
import copy
import hashlib
import json
import shlex
from dataclasses import dataclass, field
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


_PARSED = {}


def _definition(key, frozen):
    """A frozen placement -> (digest, store spec, worker spec), parsed by the current reader; None when unusable or of another
    key. Parsed once per content."""
    if not isinstance(frozen, dict):
        return None
    try:
        body = json.dumps(frozen, sort_keys=True, separators=(",", ":"), default=str)
    except (TypeError, ValueError):
        return None
    digest = hashlib.sha256(body.encode()).hexdigest()
    if (digest, key) in _PARSED:
        return copy.deepcopy(_PARSED[digest, key])
    import spec as S
    out = None
    if type(frozen.get("version")) is int and frozen["version"] == 1 and isinstance(frozen.get("store"), dict):
        try:
            store = S.from_sent(copy.deepcopy(frozen["store"]))
            worker = S.from_sent(copy.deepcopy(frozen["worker"]) if "worker" in frozen else S.sendable(frozen["store"]))
            if store.get("key") == key and worker.get("key") == key:
                out = digest, store, worker
        except (S.SpecError, KeyError, TypeError, ValueError):
            out = None
    if len(_PARSED) > 4096:
        _PARSED.clear()
    _PARSED[digest, key] = out
    return copy.deepcopy(out)


class Removal(NamedTuple):
    """The original request's conditions, or the time its removal was confirmed."""
    idle: tuple | None = None
    held: str | None = None
    dropped: float | None = None
    keep: tuple = ()
    unchanged: str | None = None


@dataclass(frozen=True)
class Copy:
    """One placement record in the current format: its assignment, its executor acceptance and the definition frozen at
    dispatch. Only Copy.of builds one; an equal Copy is the same generation."""
    placement: Placement
    accepted: bool
    remote_added: float | None
    removal: Removal | None
    definition: str
    store: dict = field(compare=False, repr=False)
    worker: dict = field(compare=False, repr=False)

    @property
    def dropping(self):
        return self.removal is not None

    @classmethod
    def of(cls, key, rec):
        """None unless rec has a valid token and staging time, a boolean acceptance with the matching executor entry time (an
        acceptance still to verify has none, unless a removal recorded the row it removes) and a definition of this key."""
        if not isinstance(rec, dict):
            return None
        placement = Placement.of(rec)
        accepted, remote = rec.get("accepted"), rec.get("remote_added")
        if not placement.valid() or type(accepted) is not bool:
            return None
        removal = None
        if "drop_pending" in rec:
            if rec["drop_pending"] != placement.claim_token or "dropped" in rec or not proto.valid_stamp(remote):
                return None
            idle, held = rec.get("drop_if_idle"), rec.get("drop_if_held")
            if "drop_if_idle" in rec:
                if ("drop_if_held" in rec or not isinstance(idle, (list, tuple)) or len(idle) != 2
                        or not proto.same_stamp(idle[0], remote) or idle[1] not in proto.RESTING):
                    return None
            elif "drop_if_held" in rec and (not isinstance(held, str) or not proto.ready_held(held)):
                return None
            keep = rec.get("drop_if_keep", [])
            if not isinstance(keep, list) or any(not isinstance(v, list) or len(v) != 2 or not isinstance(v[0], str)
                                                 or not proto.valid_stamp(v[1]) for v in keep):
                return None
            unchanged = rec.get("drop_if_unchanged")
            if "drop_if_unchanged" in rec and (not idle or not isinstance(unchanged, str) or not unchanged):
                return None
            removal = Removal(tuple(idle) if idle else None, held, keep=tuple(tuple(v) for v in keep), unchanged=unchanged)
        elif any(k in rec for k in ("drop_if_idle", "drop_if_held", "drop_if_keep", "drop_if_unchanged")):
            return None
        elif "dropped" in rec:
            if not proto.valid_stamp(rec["dropped"]):
                return None
            removal = Removal(dropped=rec["dropped"])
        if accepted or remote is not None:
            if not proto.valid_stamp(remote) or not accepted and removal is None:
                return None
        parsed = _definition(key, rec.get("frozen"))
        if parsed is None:
            return None
        return cls(placement, accepted, remote, removal, *parsed)

    def same(self, key, row):
        return Copy.of(key, row) == self

    def spec(self, *, worker=False):
        return copy.deepcopy(self.worker if worker else self.store)


@dataclass(frozen=True)
class ExecutorSubmission:
    placement: Placement
    remote_added: float

    def matches(self, key, row):
        """The current placement it names, either still to accept (first acceptance) or accepted with exactly this entry time."""
        c = Copy.of(key, row)
        if c is None or c.dropping or c.placement != self.placement or not proto.valid_stamp(self.remote_added):
            return False
        return proto.same_stamp(c.remote_added, self.remote_added) if c.accepted else c.remote_added is None


@dataclass(frozen=True)
class ProgressID(ExecutorSubmission):
    """Hub entry, assignment, staged copy, executor entry and frozen definition. Only Hub times share a clock."""
    added: float
    definition: str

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
        return proto.TRANSFER_STEPS[self.verb]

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
            parser.add_argument("--first", action="store_true")
            parser.add_argument("--prepare-from")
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
            if action.get("prepare_from"):
                suffix += " --prepare-from " + shlex.quote(action["prepare_from"])
            if action.get("env_pins"):
                suffix += " --env-pins " + shlex.quote(json.dumps(action["env_pins"], separators=(",", ":")))
            if action.get("first") and not action.get("verify"):
                suffix += " --first"
        return f"{self.verb} {site} {arg}{suffix}"


STAGE = Transfer("stage", "stage", "staging {key} to {label}", "staging for {key} to {label}",
                 "stage inputs and add to the remote queue")
RESTAGE = Transfer("restage", STAGE.verb, "restaging missing inputs for {key} to {label}", "restage of missing inputs for {key} to {label}")
FETCH = Transfer("fetch", "fetch", "fetching {key} from {label}", "fetch of {key} from {label}",
                 "fetch a finished task, verify it and put it in the store data dir", "{key} is done on {label}; started its fetch ({job})")
TRANSFERS = {op.op: op for op in (STAGE, RESTAGE, FETCH)}


class Op(NamedTuple):
    edit: str | None = None
    copy: bool = False
    yields: bool = False
    changes_queue: bool = False
    clears: bool = False
    competes: bool = False


OPS = dict(replace=Op("replace", True), forget=Op("forget", True, changes_queue=True, competes=True), rresume=Op("resume", True, changes_queue=True, competes=True),
           rnice=Op("set-nice", True), rstop=Op("stop", changes_queue=True, clears=True),
           drop=Op(yields=True, changes_queue=True, clears=True), abandon=Op(yields=True, clears=True),
           withdraw=Op(yields=True, changes_queue=True), rhold=Op(yields=True, changes_queue=True), fetch=Op(clears=True),
           stage=Op(competes=True), restage=Op(competes=True))
NO_OP = Op()


class Candidate(dict):
    """A planned action that makes an existing copy run again (resume, retry, a repeated input transfer, adopting a staged copy):
    it competes with new work for a ready slot and the disk and runs only once chosen. site: where the copy is; inputs: what it
    still has to send (None nothing, "missing" the inputs not on site, "all" its private and missing shared inputs)."""

    def __init__(self, site, inputs, **action):
        super().__init__(**action)
        self.site, self.inputs = site, inputs


def op(action):
    return OPS.get(action["op"] if isinstance(action, dict) else action, NO_OP)

def task_transfer_job(job, key):
    """Use explicit transfer identity rather than guessing ownership from a shared key string."""
    return job.get("key") == key and job.get("step") in proto.TASK_TRANSFER_STEPS


def repair(added, input_since):
    return "repair-" + proto.digest([float(added), float(input_since)])


def partial_return(state, generation):
    """The placement's synced_failure receipt for one partial return: a capacity hold (state None, generation its stop record)
    or a failed or stopped copy of mounted outputs."""
    return f"return-{generation}" if state is None else f"{state}-{generation}"


def failed(job):
    return job is not None and job["state"] in ("failed", "stopped")


def channel(job):
    if job.get("step") not in proto.TASK_TRANSFER_STEPS:
        return job["name"]
    return job["step"], job.get("key"), job.get("to"), bool(job.get("placement")), bool(job.get("claim_token"))


def _transfers(rows):
    """Lost processes neither consume retry budget nor supersede earlier evidence."""
    for job in rows:
        step, key = job.get("step"), job.get("key")
        if step in proto.TASK_TRANSFER_STEPS and key and job["state"] != "lost":
            if not job.get("claim_token") and not job.get("placement"):
                continue
            yield (step, key, job.get("to"), job.get("claim_token"), job.get("placement")), job


def _latest(rows, claim=None):
    """Select the newest request per channel before filtering consumed attempts."""
    current = {}
    for identity, job in _transfers(reversed(rows)):
        if claim:
            _, key, site, token, _ = identity
            lease = claim(key) or {}
            if not token or lease.get("token") != token or lease.get("assigned") != (job.get("prepare_from") or site):
                continue
        group = channel(job)
        generation, attempts = current.setdefault(group, (identity, []))
        if generation == identity and not job.get("retried") and not job.get("withdrawn"):
            attempts.append(job)
    return [attempts for _, attempts in current.values() if attempts]


def unresolved(rows, claim):
    """Latest operation per channel under the live assignment, newest attempt first."""
    return [attempts for attempts in _latest(rows, claim) if failed(attempts[0])]


def retry_records(rows):
    """Keep failures for each current transfer, including while its next attempt runs."""
    from itertools import islice
    return {j["id"] for attempts in _latest(rows) if attempts[0]["state"] != "done"
            for j in islice(filter(failed, attempts), len(proto.XFER_WAITS) + 1)}


class History:
    """Index Hub jobs (oldest first) by transfer identity, for one site or the current assignments."""

    def __init__(self, rows, queue, site=None, code=0):
        self.io: dict[tuple, list[Row]] = {}
        self.staging = set()
        self.code = code
        for (step, key, target, token, placement), job in _transfers(rows):
            if job.get("retried") or job.get("withdrawn"):
                continue
            task = queue.get(key) or {}
            owner = site or task.get("assigned")
            if not owner or target != owner:
                continue
            if step == STAGE.step and job["state"] == "running":
                self.staging.add(key)
            if token == task.get("claim_token"):
                self.io.setdefault((step, key, placement), []).append(job)

    def last(self, op: Transfer, key, placement=None) -> Row | None:
        return next(reversed(self.io.get((op.step, key, placement), ())), None)

    def status(self, op: Transfer, key, now, placement=None) -> tuple[Phase, Row | None]:
        latest = self.last(op, key, placement)
        if latest is None:
            return Phase.START, None
        if not failed(latest):
            return (Phase.DONE if latest["state"] == "done" else Phase.WAIT), latest
        waits = proto.XFER_WAITS
        count = sum(failed(j) and j["started"] >= self.code for j in self.io[op.step, key, placement])
        if latest["state"] == "stopped" or count > len(waits):
            return Phase.STUCK, latest
        if not count:
            return Phase.START, latest
        due = latest["ended"] + waits[count - 1]
        return (Phase.START if now >= due else Phase.WAIT), latest
