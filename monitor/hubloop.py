#!/usr/bin/env python3
"""The hub loop, inside taskq hub run (polled once a second): scheduling passes, one at a time, and the hub's timers
(queue/README.md "The hub loop").

    taskq hub poke [--wait]    ask for a pass now (--wait: until it has run, then print how it ended)
"""
import argparse
import json
import os
import re
import secrets
import signal
import subprocess
import sys
import tempfile
import threading
import time
import urllib.request
from contextlib import ExitStack, contextmanager
from datetime import datetime

HERE = os.path.dirname(os.path.abspath(__file__))
CORE = os.path.dirname(HERE)
for _d in ("queue", "sites", "sync"):
    sys.path.insert(0, os.path.join(CORE, _d))
sys.path.insert(0, HERE)
import cfg  # noqa: E402
import project  # noqa: E402
import common as C  # noqa: E402
import proto as P  # noqa: E402
import hubstate as HS  # noqa: E402
import push as PU  # noqa: E402

TIMERS = ("progress", "git", "housekeep", "heartbeat", "eta")
HOUR = 3600
WHY = {"cmd": "taskq {}", "poke": "taskq hub poke", "job": "hub job {} ended"}


@contextmanager
def pass_step(stuck, unknown, name, kind="error"):
    """One failed action, including a broken import, must not prevent the other actions or alerts."""
    try:
        yield
    except Exception as e:  # noqa: BLE001
        unknown.add((name if kind == "error" else kind, None))
        stuck[P.alert_id(name, kind)] = f"{name} {kind}: {type(e).__name__}: {e}"[:300]


def dispatch(a, s, stuck, lap, refresh_queue):
    """Schedule once. Only confirmed edits invalidate the queue. Finish removals released by this same pass."""
    messages, after, intent_lines, relay_t = [], [], [], {}
    unknown = s["unknown"]
    if (s.get("jobs") or {}).get(cfg.mtab().hub()) is None:
        a.reason = "Hub jobs unavailable"
        with pass_step(stuck, unknown, "relay"):
            import relay
            lines, errors = relay.enforce_drains(dry=a.dry_run)
            messages.extend(lines)
            stuck.update(errors)
    else:
        done = []
        with pass_step(stuck, unknown, "advance"):  # queue downstream steps first so this pass can send them
            import advance
            done, st = advance.run(s, dry=a.dry_run, say=after)
            stuck.update(st)
        if done and not a.dry_run:
            with pass_step(stuck, unknown, "advance-refresh"):
                refresh_queue(s)
        lap("advance")
        with pass_step(stuck, unknown, "intent"):
            import intents
            intent_lines, edited, st = intents.run(dry=a.dry_run)
            stuck.update(st)
            if edited:
                refresh_queue(s)
        lap("intents")
        with pass_step(stuck, unknown, "relay"):
            import relay
            ev, st = relay.run_all(s, dry=a.dry_run, times=relay_t)
            messages.extend(ev)
            stuck.update(st)
        lap("feed")
        with pass_step(stuck, unknown, "backup"):
            import backup
            ev, st = backup.run_due(s, dry=a.dry_run)
            messages.extend(ev)
            stuck.update(st)
        lap("backup")
        with pass_step(stuck, unknown, "intent"):
            import intents
            stuck.update(intents.run(dry=a.dry_run, kinds=("rm",))[2])
    return messages, after, intent_lines, relay_t


def mark_live():
    """Publish the active project and desired Web grants together; mode transitions get a new grant epoch."""
    root = None if cfg.standalone() else os.path.realpath(cfg.project_dir())
    origin = project.origin(root) if root and os.path.exists(os.path.join(root, ".git")) else None
    path = P.site_file(P.LIVE)
    table = cfg.mtab()
    proxies = P.ui_addresses(table.machine(table.hub()).get("ui_proxy"))
    old = {}
    try:
        with open(path) as f:
            old = json.load(f)
    except (OSError, ValueError):
        pass
    same = (isinstance(old, dict) and "repo" in old and old["repo"] == root and old.get("web_proxies") == proxies
            and isinstance(old.get("web_epoch"), str) and re.fullmatch(r"[0-9a-f]{32}",old["web_epoch"]))
    stamp = old["web_epoch"] if same else secrets.token_hex(16)
    record = dict(repo=root, origin=origin, t=int(time.time()), web_proxies=proxies, web_epoch=stamp)
    try:
        C.atomic_write(path, json.dumps(record), mode=0o600)
        C.fsync_paths([path])
    except OSError as e:
        print(f"{path} not written: {e}", file=sys.stderr)
        return None
    return record


def taskq(*args):
    mode = ["--no-project"] if cfg.standalone() else ["--project", cfg.project_dir()]
    return [os.path.join(CORE, "bin", "taskq"), *mode, *args]


def env():
    return dict(os.environ, TASKQ_PASS="1")


def kill(p, grace=5):
    """Stop only our child's session. An uninterruptible child must not stall supervision."""
    for sig, timeout in ((signal.SIGTERM, grace), (signal.SIGKILL, 1)):
        try:
            os.killpg(p.pid, sig)
        except ProcessLookupError:
            pass
        try:
            p.wait(timeout=timeout)
            return True
        except subprocess.TimeoutExpired:
            continue
    return False


def publication_path():
    return P.site_file(os.path.join(P.CONFIG_DIR, P.HUB_RUN + ".publication.json"))


def pending_publication():
    try:
        os.stat(publication_path())
    except FileNotFoundError:
        return False
    except OSError:
        return True  # A journal we cannot read must not silently permit a pass.
    return True


def sync_publication_dir():
    fd = os.open(os.path.dirname(publication_path()), os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def write_publication(core, app):
    entry = {label: dict(root=os.path.realpath(change.root), before=change.before, target=change.target)
             for label, change in (("core", core), ("project", app)) if change}
    entry["core"]["storage"] = cfg.hub_storage()
    C.write_json(publication_path(), entry, mode=0o600)
    sync_publication_dir()
    return entry


def read_publication(repo):
    try:
        with open(publication_path(), encoding="utf-8") as file:
            data = json.load(file)
        roots = publication_roots(repo)
        if not isinstance(data, dict) or set(data) != set(roots):
            raise ValueError("wrong checkouts for recorded update")
        if data["core"]["storage"] != cfg.hub_storage():
            raise ValueError("Hub state or database changed during publication")
        for label, root in roots.items():
            row = data[label]
            if not root or row["root"] != os.path.realpath(root):
                raise ValueError("pending update belongs to another checkout")
            for k in ("before", "target"):
                if not re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", row[k]):
                    raise ValueError("invalid revision")
        return data
    except FileNotFoundError:
        return None
    except (OSError, ValueError, TypeError, KeyError) as err:
        raise project.PublicationError(f"cannot confirm pending Hub publication: {err}") from None


def publication_roots(repo):
    roots = {"core": CORE}
    if repo and os.path.exists(os.path.join(repo, ".git")) and not os.path.samefile(repo, CORE):
        roots["project"] = repo
    return roots


@contextmanager
def publication_locks(repo):
    with ExitStack() as locks:
        lock = C.flock(C.pass_lock_path(), wait=False)
        if lock is None:
            raise BlockingIOError("pass or migration holds the publication lock")
        locks.enter_context(lock)
        for root in publication_roots(repo).values():
            locks.enter_context(project.update_lock(root, wait=False))
        yield


def confirm(repo, entry):
    if read_publication(repo) != entry or any(project._git(r["root"], "rev-parse", "HEAD") != r["target"]
                                            or project._git(r["root"], "status", "--porcelain")
                                            for r in entry.values()):
        raise project.PublicationError("recorded Hub revisions are not clean and live")


def clear_publication(repo, entry):
    """Still under the same pass and checkout locks as the live moves."""
    confirm(repo, entry)
    project.preflight(CORE, repo, hub=True, storage=entry["core"]["storage"])
    confirm(repo, entry)
    os.unlink(publication_path())
    sync_publication_dir()


def database_identity():
    import db
    path = os.path.realpath(db.path())
    try:
        st = os.stat(path)
    except FileNotFoundError:
        return path, None
    return path, st.st_dev, st.st_ino, db.schema_version(path)


def git_sync(repo=None, *, cancelling=lambda: False, authorize=lambda: None):
    """Prepare in private worktrees. Recovery uses journaled local commits even if origin is down."""
    entry = read_publication(repo)
    roots = publication_roots(repo)
    with ExitStack() as staging:
        changes = {}

        @staging.push
        def guard_cleanup(_type, error, _tb):
            # A preview cleanup error can arrive after the live journal has already been cleared.
            if error and not isinstance(error, project.PublicationError) and any(c.publishing for c in changes.values()):
                raise project.PublicationError(f"cannot finish Hub update: {error}") from error

        with project.budget(P.GIT_WAIT):
            identities = {k: (os.path.realpath(r), project.origin(r)) for k, r in roots.items()}
            changes = {k: staging.enter_context(project.prepare(r, tries=5 if k == "core" else 1, isolated=True,
                                                               target=entry[k]["target"] if entry else None))
                       for k, r in roots.items()}
            core, app = changes["core"], changes.get("project")
            changed = dict(core=core.changed, project=bool(app and app.changed))
            if not entry and not any(changed.values()):
                return changed
            preview = app.preview if app else (core.preview if repo and os.path.samefile(repo, CORE) else repo)
            database = database_identity()
            storage = cfg.hub_storage()
            project.preflight(core.preview, preview, hub=True, live_repo=repo, storage=storage)
        authorize()
        with publication_locks(repo), project.budget(P.GIT_WAIT):
            if read_publication(repo) != entry or publication_roots(repo) != roots:
                raise project.PublicationError("Hub publication changed during staging")
            for label, c in changes.items():
                if (os.path.realpath(c.root), project.origin(c.root)) != identities[label]:
                    raise RuntimeError("checkout identity changed during staging")
                if entry and c.before not in (entry[label]["before"], c.target):
                    raise project.PublicationError("unexpected live revision during recovery")
                c.check()
                if project._git(c.root, "status", "--porcelain"):
                    raise RuntimeError(f"{c.root} has local changes, refusing to update")
            # Migration and replacement invalidate the preview. Normal scheduling writes do not.
            if cfg.hub_storage() != storage or database_identity() != database:
                raise BlockingIOError("Hub database changed during staging")
            if cancelling():
                raise RuntimeError("Hub stopped before publishing checkout updates")
            if not entry:
                entry = write_publication(core, app)
            for c in changes.values():
                if cancelling():
                    raise project.PublicationError("Hub stopped during publication")
                c.publish()
            clear_publication(repo, entry)
    if changed["core"]:
        try:
            subprocess.run(["bash", os.path.join(CORE, "skills", "link.sh")], capture_output=True, timeout=10, check=True)
        except (OSError, subprocess.SubprocessError) as e:
            print(f"taskq updated; optional skill links could not be refreshed: {e}", file=sys.stderr)
    return changed


def reach(at, root):
    """TASKQ_AT on the Hub (checkout identity): return once root, the hub's clone, has
    the commit, asking the loop for its git step when it does not yet; raises RuntimeError for another project's checkout, when
    taskq hub run is not up, when the git step asked for failed or ended without the commit, or after GIT_WAIT."""
    try:
        context = json.loads(at)
        origin, commit, location = (context[k] for k in ("origin", "commit", "project"))
        if not all(isinstance(x, str) for x in (origin, commit, location)) or not re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", commit) or not location:
            raise ValueError("missing checkout fields")
    except (TypeError, ValueError, KeyError) as e:
        raise RuntimeError(f"invalid forwarded project identity: {e}") from None
    mine_location = project.checkout_location(root)
    if location != mine_location:
        raise RuntimeError(f"typed in project {location!r}; the Hub is configured for project {mine_location!r}")
    mine = project.origin(root)
    if origin and mine and origin != mine:
        raise RuntimeError(f"typed in a checkout of {origin}; the hub runs {mine}")

    def has():
        present = subprocess.run(["git", "-C", root, "merge-base", "--is-ancestor", commit, "HEAD"], capture_output=True, timeout=60)
        return present.returncode == 0 and not pending_publication()

    if has():
        return
    if C.hub_run() is None:
        raise RuntimeError(f"the hub's clone does not have {commit[:12]}, and taskq hub run, which syncs it, is not up")
    asked = time.time()
    HS.poke("git")
    lo = cfg.hub_run_state().get("loop") or {}
    busy = lo.get("state") == "pass" and lo.get("since")
    when = f"once the pass running since {datetime.fromtimestamp(lo['since']):%H:%M} ends" if busy else "now"
    print(f"taskq: waiting for the hub's clone to reach {commit[:12]} (taskq hub run syncs it {when}; at most {P.GIT_WAIT // 60} min)",
          file=sys.stderr)
    end = time.monotonic() + P.GIT_WAIT
    while time.monotonic() < end:
        time.sleep(2)
        if has():
            return
        g = cfg.hub_run_state().get("git") or {}
        if (g.get("start") or 0) >= asked and g.get("end"):
            if g.get("error"):
                raise RuntimeError(f"the hub's clone does not have {commit[:12]}: syncing it failed: {g['error']}")
            if not has():
                raise RuntimeError(f"the hub's clone, synced with its origin's main, does not have {commit[:12]}")
            return
    raise RuntimeError(f"the hub's clone did not reach {commit[:12]} within {P.GIT_WAIT // 60} min (taskq hub run --check; its log says why)")


def heartbeat():
    url = os.environ.get("TASKQ_HEARTBEAT")
    if url:
        urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": "taskq"}), timeout=10).read()


def predicting():
    """Whether any Slurm executor has a GPU partition for taskq site eta to read."""
    table = cfg.mtab()
    return any(((table.machine(n).get("jobs") or {}).get("gpu") or {}).get("partition") for n in table.names("slurm"))


def pass_delay(fails):
    low, high = P.CRASH_BACKOFF
    return min(low * 2 ** min(fails - 1, 20), high)


def choose(now, *, occupied, publication, schedule, maintenance, last, gap, retry):
    """One serial slot. Times already include debounce, launch and lock backoff."""
    if occupied:
        return None
    if publication:
        return publication if publication != "wait" else None
    eligible = [(since, mode) for mode, since in maintenance.items()
                if retry.get(mode, (0, 0))[1] <= now and since <= now
                and (now - since >= P.PASS_EVERY or gap >= (min(P.PROGRESS_GAP, P.PASS_GAP) if mode == "progress" else P.PASS_GAP))]
    if eligible:
        since, mode = min(eligible)
        if schedule > now or (last == "schedule" and now - since >= P.PASS_EVERY):
            return mode
    return "schedule" if schedule <= now else None


def reason(name):
    kind, _, rest = name.partition(".")
    return WHY[kind].format(rest.rpartition(".")[0].replace("-", " ")) if kind in WHY else name


def receipt(name):
    if re.fullmatch(r"poke\.wait\.[a-f0-9]+", name):
        return cfg.state(P.RECEIPTS, name)


def decision_error(rc, result):
    """The supervisor and the waiter must agree even when the child exited normally."""
    if not isinstance(result, dict):
        result = {}
    if rc == 0 and result.get("complete") is True:
        return None
    return result.get("reason") or (f"pass exited {rc}" if rc else "missing or incomplete scheduling result")


def result_of(pr):
    """The private descriptor is inherited only by this child and read only after reap."""
    with pr["output"] as f:
        try:
            f.seek(0)
            result = json.loads(f.read(4096))
        except (OSError, ValueError):
            return {}
    if not isinstance(result, dict) or result.get("id") != pr["id"]:
        return {}
    if "next_window" in result and not P.valid_stamp(result["next_window"]):
        return {}
    running = result.get("running")
    if running is not None and (type(running) is not int or running < 0):
        return {}
    if result.get("complete") is True:
        stamp, age = result.get("observed"), result.get("observation_age", 0)
        if type(stamp) not in (int, float) or not 0 < stamp < float("inf") or type(age) not in (int, float) or not 0 <= age < float("inf"):
            return {}
    return result


def child_exit(child, now, limit, log):
    """Poll a dedicated session. Never free its slot before the leader is reaped."""
    rc = child["p"].poll()
    if rc is not None:
        return "killed" if "kill_after" in child else rc
    if now - child["start"] > limit and now >= child.get("kill_after", 0):
        first = "kill_after" not in child
        try:
            os.killpg(child["p"].pid, signal.SIGTERM if first else signal.SIGKILL)
        except ProcessLookupError:
            pass
        child["kill_after"] = now + 3 if first else float("inf")
        log(f"{child['mode']} exceeded {limit}s, sent {'TERM' if first else 'KILL'}")
    return None


class Loop:
    """All short deadlines use monotonic seconds anchored at startup. Convert to wall time for disk."""
    def __init__(self, beat, save, log, now, prev=None, timers=TIMERS):
        prev = prev or {}
        previous = prev.get("loop") or {}
        self.beat, self.save, self.log, self.enabled = beat, save, log, set(timers)
        self.started, self.busy, self.offset = now, 0.0, 0.0
        self.pass_cmd = taskq("internal", "pass")
        self.wakes = dict.fromkeys(previous.get("pending_wakes") or (), now)
        self.retry_reasons = ["start of taskq hub run"]
        self.wake_cleanup = set(previous.get("wake_cleanup") or ())
        self.cleanup_after = self.prune_after = 0.0
        self.proc = self.git = self.eta = self.ping = self.delivery = None
        self.next_window = None
        self.last_start = self.last_end = self.retry_at = self.scan_at = 0.0
        self.last_success = self.lock_since = self.failure = None
        self.checked_unknown = False
        self.last_valid = previous.get("last_success")
        self.waiting, self.hints, self.next_hints = {}, {}, {}
        self.progress_sites = []
        self.fails, self.running = 0, None
        self.spawn_failures, self.spawn_after = 0, 0.0
        self.maintenance_retry = {}
        self.git_fail = self.git_result = None
        self.sync_pending = pending_publication() or bool((prev.get("git") or {}).get("incomplete"))
        self.git_cancelled = False
        self.ready, self.commit = threading.Event(), threading.Event()
        self.git_start = self.notify_at = 0.0
        self.alerts, self.restart = dict(previous.get("alerts") or {}), False
        self.timers = {k: min(v, now) for k, v in (prev.get("timers") or {}).items() if k in TIMERS}
        if self.sync_pending:
            self.timers["git"] = 0
        beat.update(last_pass=prev.get("last_pass"), git=prev.get("git"))
        self.publish(now)

    def blocked(self):
        """Only a live switch, an unsettled journal or a pending exec fences local services."""
        return self.restart or self.sync_pending or self.commit.is_set() or pending_publication()

    def children(self):
        if self.git is not None or (self.eta and self.eta.is_alive()):
            return None
        return {self.proc["p"].pid} if self.proc else set()

    def blocker(self, now):
        if self.blocked():
            return "checkout verification failed" if (self.beat.get("git") or {}).get("error") else "waiting for checkout verification"
        if self.spawn_failures:
            return "cannot start pass"
        if self.lock_since is not None:
            return "pass lock busy"
        if self.failure:
            return self.failure
        if self.proc and now - self.proc["start"] >= P.PASS_SLOW:
            return f"{self.proc['mode']} running for {int(now - self.proc['start'])}s"
        if self.last_success is None:
            return "awaiting first scheduling decision"
        if now - self.last_success >= P.PASS_EVERY + P.PASS_SLOW:
            return "scheduling overdue"

    def next_schedule(self):
        periodic = self.last_start + P.PASS_EVERY
        return min(periodic, self.next_window - self.offset) if self.next_window else periodic

    def publish(self, now):
        self.beat["timers"] = {k: t + self.offset if t else 0 for k, t in self.timers.items()}
        self.beat["loop"] = dict(state="pass" if self.proc else "idle", since=int((self.proc or {}).get("wall", self.last_end + self.offset)),
                                 dirty=list(dict.fromkeys([*self.retry_reasons, *map(reason, self.wakes)])),
                                 next=int(self.next_schedule() + self.offset),
                                 fails=self.fails, retry_at=int(max(self.retry_at, self.spawn_after) + self.offset) if self.retry_at or self.spawn_after else None,
                                 maintenance={mode: dict(fails=fails, retry_at=int(at + self.offset)) for mode, (fails, at) in self.maintenance_retry.items()},
                                 last_success=self.last_valid, blocked=self.blocker(now), running=self.running,
                                 lock_since=self.lock_since + self.offset if self.lock_since else None,
                                 pending_wakes=sorted(set(self.wakes) | set((self.proc or {}).get("names", ()))),
                                 wake_cleanup=sorted(self.wake_cleanup),
                                 busy=round(self.busy / max(now - self.started, 1), 3), alerts=dict(self.alerts))
        self.save()

    def alert(self, pid, text, now):
        if pid not in self.alerts:
            self.notify_at = 0
        self.alerts[pid] = text
        self.notify(now)

    def notify(self, now):
        if not self.alerts or now < self.notify_at or (self.delivery and self.delivery.is_alive()):
            return
        def send(alerts):
            for key, text in alerts:
                if self.alerts.get(key) == text:
                    if error := PU.once(key, text, datetime.fromtimestamp(now + self.offset)):
                        self.log(error)
                    if key not in self.alerts:
                        PU.recovered(key)
        self.notify_at = now + P.HUB_STEP
        self.delivery = threading.Thread(target=send, args=(list(self.alerts.items()),), daemon=True)
        self.delivery.start()

    def clear(self, pid, now):
        if self.alerts.pop(pid, None) is not None:
            if error := PU.recovered(pid):
                self.log(error)

    def remove_wake(self, name, now):
        try:
            os.unlink(cfg.state(P.WAKE, name))
        except FileNotFoundError:
            pass
        except OSError as e:
            self.wake_cleanup.add(name)
            if now >= self.cleanup_after:
                self.log(f"could not remove a consumed wake file ({e}); it will not queue work again")
                self.cleanup_after = now + 60
            return
        self.wake_cleanup.discard(name)

    def read_wakes(self, now):
        if now >= self.prune_after:
            self.prune_after = now + P.HUB_STEP
            try:
                with os.scandir(cfg.state(P.RECEIPTS)) as entries:
                    for entry in entries:
                        if receipt(entry.name) and now + self.offset - entry.stat().st_mtime > 2 * P.PASS_MAX + 120:
                            os.unlink(entry.path)
            except OSError:
                pass
        try:
            names = set(os.listdir(cfg.state(P.WAKE)))
        except OSError:
            return
        previous = self.wake_cleanup.copy()
        self.wake_cleanup.intersection_update(names)
        consumed = self.wake_cleanup | set((self.proc or {}).get("names", ()))
        for n in sorted(names):
            if n in consumed:
                if now >= self.cleanup_after:
                    self.remove_wake(n, now)
            elif n.startswith("git."):
                self.timers["git"] = 0
                self.publish(now)
                self.remove_wake(n, now)
            elif n not in self.wakes:
                try:
                    self.wakes[n] = min(now, os.stat(cfg.state(P.WAKE, n)).st_mtime - self.offset)
                except OSError:
                    self.wakes[n] = now
        if previous != self.wake_cleanup:
            self.publish(now)

    def due_timer(self, name, every, now):
        return name in self.enabled and now - self.timers.get(name, 0) >= every

    def start(self, mode, now):
        names, why = {}, {"progress": "progress timer", "housekeep": "daily upkeep"}.get(mode)
        if mode == "schedule":
            names = self.wakes
            why = ", ".join(dict.fromkeys([*self.retry_reasons, *map(reason, names)]))[:600] or f"{P.PASS_EVERY // 60} min since the last pass"
        token = secrets.token_hex(16)
        output = None
        try:
            output = tempfile.TemporaryFile()
            args = self.pass_cmd + ["--why", why, "--round", token, "--result-fd", str(output.fileno())]
            if mode != "schedule":
                args.append(f"--{mode}")
            if mode == "progress":
                args.extend(self.progress_sites)
            begin = time.monotonic()
            p = subprocess.Popen(args, stdin=subprocess.DEVNULL, start_new_session=True, env=env(), pass_fds=(output.fileno(),))
        except OSError as e:
            if output:
                output.close()
            self.spawn_failures += 1
            self.spawn_after = now + pass_delay(self.spawn_failures)
            msg = f"could not start {mode} pass: {e.strerror or str(e)}; retrying"
            self.alert(P.alert_id("health", "pass-start"), msg, now)
            self.log(msg)
            self.publish(now)
            return
        self.spawn_failures, self.spawn_after = 0, 0.0
        wall = now + self.offset
        self.proc = dict(p=p, start=now, wall=wall + time.monotonic() - begin, why=why, mode=mode,
                         names=names, id=token, output=output, selected=wall, previous=self.retry_reasons)
        self.log(f"pass ({mode}): {why}")
        if mode == "schedule":
            self.next_window = None
            self.wakes, self.retry_reasons, self.last_start = {}, [], now
        self.clear(P.alert_id("health", "pass-start"), now)
        self.publish(now)
        for n in names:
            self.remove_wake(n, now)
        if self.wake_cleanup:
            self.publish(now)

    def stop_pass(self):
        if self.proc:
            if not kill(self.proc["p"]):
                self.log("pass child still awaiting reap after KILL")
                return
            self.proc["output"].close()
            self.proc = None

    def check_pass(self, now):
        pr = self.proc
        mode = pr["mode"]
        limit = P.PASS_MAX if mode == "schedule" else min(P.PASS_MAX, P.PASS_EVERY)
        timing_out = "kill_after" not in pr
        rc = child_exit(pr, now, limit, self.log)
        timeout_key = P.alert_id("health", mode + "-timeout")
        if timing_out and "kill_after" in pr:
            self.alert(timeout_key, f"{mode} pass exceeded {limit}s and was stopped ({pr['why'][:200]})", now)
        if rc is None:
            return
        result, took = result_of(pr), now - pr["start"]
        self.proc, self.last_end = None, now
        self.busy += took
        busy = rc == P.EXIT["pass_busy"]
        if busy:
            self.lock_since = self.lock_since or pr["start"]
        else:
            self.lock_since = None
        if rc == 0 and result.get("running") is not None:
            self.running = result["running"]
        elif mode == "progress" and rc == 0 and self.running is None:
            self.checked_unknown = True
        error = decision_error(rc, result) if mode == "schedule" else None
        if rc == 0 and not error:
            self.clear(timeout_key, now)
            if mode == "schedule":
                self.next_window = result.get("next_window")
                self.fails, self.retry_at, self.failure = 0, 0.0, None
                self.last_success = now - result.get("observation_age", 0)
                self.last_valid = result.get("observed", now + self.offset)
                self.clear(P.alert_id("health", "stalled"), now)
            else:
                self.maintenance_retry.pop(mode, None)
                self.waiting.pop(mode, None)
                if mode == "progress":
                    self.hints = self.next_hints
                if mode != "progress" or not self.progress_sites:
                    self.timers[mode] = pr["start"]
        elif busy:
            self.wakes.update(pr["names"])
            if mode == "schedule":
                self.last_start = 0
                self.retry_reasons = pr["previous"]
            self.log("another pass holds the lock (taskq self migrate?): trying again shortly")
        else:
            if mode == "schedule":
                self.fails += 1
                self.failure = error
                wait = pass_delay(self.fails) if rc else P.PASS_EVERY
                self.retry_at = now + wait if rc else 0
                if rc:
                    self.last_start = 0
                    self.retry_reasons = [pr["why"]]
            else:
                failures = self.maintenance_retry.get(mode, (0, 0))[0] + 1
                wait = pass_delay(failures)
                self.maintenance_retry[mode] = (failures, now + wait)
                self.waiting[mode] = now
            self.log(f"pass ({mode}) ended with {rc} after {took:.0f} s: again in {wait:.0f} s")
        lp = self.beat["last_pass"] = dict(mode=mode, why=pr["why"], names=sorted(pr["names"]), start=pr["wall"],
                                           selected=pr["selected"], requested=min(pr["names"].values()) + self.offset if pr["names"] else None,
                                           end=now + self.offset, took=round(took), rc=rc, result=result)
        if not busy:
            for name in pr["names"]:
                if path := receipt(name):
                    try:
                        C.write_json(path, dict(lp, names=[name]), mode=0o600)
                    except OSError as e:
                        lp.setdefault("receipt_errors", []).append(name)
                        self.log(f"could not save poke receipt {name}: {e}")
        outcome = error or ("done" if rc == 0 else f"exit {rc}")
        self.log(f"pass ({mode}) {outcome} in {took:.0f} s")
        self.publish(now)

    def select(self, now, local_busy=False):
        last = self.beat.get("last_pass") or {}
        gap = now - self.last_end
        publication = None
        draining = local_busy or any(t and t.is_alive() for t in (self.eta, self.ping))
        if self.blocked():
            recover = not draining and self.sync_pending and self.git is None and self.due_timer("git", P.GIT_EVERY, now)
            publication = "recover" if recover else "wait"
        elif self.ready.is_set() and not draining:
            # Until the auxiliary jobs drain, the live checkout is still safe for passes.
            publication = "publish"
        due = []
        if self.due_timer("housekeep", P.HOUSEKEEP_EVERY, now):
            due.append("housekeep")
        if (self.running or self.running is None and not self.checked_unknown) and "progress" in self.enabled and not publication:
            if self.due_timer("progress", P.PROGRESS_EVERY, now):
                self.progress_sites = []
                due.append("progress")
            elif self.running:
                if not self.proc and now >= self.scan_at:
                    import agent_box
                    self.scan_at = now + P.PROGRESS_GAP
                    try:
                        self.next_hints = agent_box.change_hints()
                    except (OSError, ValueError) as e:
                        self.log(f"agent hints unavailable: {e}")
                    self.progress_sites = sorted(n for n, v in self.next_hints.items() if self.hints.get(n) != v)
                if self.progress_sites:
                    due.append("progress")
        self.waiting = {mode: self.waiting.get(mode, now) for mode in due}
        kinds = {n.partition(".")[0] for n in self.wakes}
        schedule = self.next_schedule()
        if self.wakes:
            schedule = min(schedule, min(self.wakes.values()) + P.DEBOUNCE)
        if kinds & {"poke", "cmd"}:
            schedule = now
        elif last.get("mode") != "progress":
            schedule = max(schedule, self.last_end + P.PASS_GAP)
        if "poke" not in kinds:
            schedule = max(schedule, self.retry_at)
        occupied = self.proc is not None or (not publication and (now < self.spawn_after or
                    (last.get("rc") == P.EXIT["pass_busy"] and gap < P.PASS_GAP)))
        return choose(now, occupied=occupied, publication=publication, schedule=schedule, maintenance=self.waiting,
                      last=last.get("mode"), gap=gap, retry=self.maintenance_retry)

    def timers_due(self, now):
        if self.blocked() or self.ready.is_set():
            return
        if self.git is None and self.due_timer("git", P.GIT_EVERY, now):
            self.start_git(now)
        if self.blocker(now) or (self.proc and now - self.proc["start"] >= P.PASS_SLOW):
            return
        if (os.environ.get("TASKQ_HEARTBEAT") and self.due_timer("heartbeat", P.HEARTBEAT_EVERY, now)
                and not (self.ping and self.ping.is_alive())):
            self.timers["heartbeat"] = now
            self.ping = threading.Thread(target=self._heartbeat, daemon=True)
            self.ping.start()
        if self.due_timer("eta", P.ETA_EVERY, now) and not (self.eta and self.eta.is_alive()):
            if not predicting():
                self.enabled.discard("eta")
                return
            self.timers["eta"] = now
            self.eta = threading.Thread(target=self._eta, daemon=True)
            self.eta.start()

    def start_git(self, now):
        self.timers["git"] = self.git_start = now
        self.git_result = None
        self.git = threading.Thread(target=self._git, daemon=True)
        self.git.start()

    def _heartbeat(self):
        try:
            heartbeat()
        except Exception as e:  # noqa: BLE001
            self.log(f"heartbeat failed: {e}")

    def _eta(self):
        try:
            r = subprocess.run(taskq("site", "eta"), stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True,
                               timeout=P.ETA_TIMEOUT, start_new_session=True)
            if r.returncode:
                self.log(f"taskq site eta failed: {(r.stderr.strip().splitlines() or [''])[-1][:300]}")
        except Exception as e:  # noqa: BLE001
            self.log(f"taskq site eta failed: {e}")

    def stop_git(self):
        self.git_cancelled = True
        if self.git is not None:
            self.git.join(timeout=65 if self.commit.is_set() else 2)

    def authorize(self):
        self.ready.set()
        while not self.commit.wait(0.2):
            if self.git_cancelled or self.sync_pending:
                raise RuntimeError("Hub stopped before publication")

    def _git(self):
        try:
            repo = None if cfg.standalone() else cfg.project_dir()
            if self.commit.is_set() and self.sync_pending and not pending_publication():
                # Out-of-band changes and pre-journal releases require local verification even offline.
                with publication_locks(repo), project.budget(P.GIT_WAIT):
                    project.preflight(CORE, repo, hub=True, storage=cfg.hub_storage())
                self.git_result = dict(core=False, project=False)
            else:
                self.git_result = git_sync(repo, cancelling=lambda: self.git_cancelled, authorize=self.authorize)
        except Exception as e:  # noqa: BLE001
            self.git_result = e

    def git_done(self, now):
        if self.timers.get("git") != 0:  # preserve a git wake arriving mid-update
            self.timers["git"] = now
        r, pid = self.git_result, P.alert_id("health", "git")
        failed = isinstance(r, Exception) or r is None
        authorized = self.commit.is_set()
        self.ready.clear()
        self.commit.clear()
        self.beat["git"] = dict(start=round(self.git_start + self.offset, 3), end=round(now + self.offset, 3), error=str(r)[-300:] if failed else None)
        if failed:
            if self.sync_pending or pending_publication() or isinstance(r, project.PublicationError):
                self.sync_pending = self.beat["git"]["incomplete"] = True
                self.log("interrupted update; pausing passes until both checkouts have been verified")
            if isinstance(r, BlockingIOError) and self.timers.get("git") != 0:
                self.timers["git"] = now - P.GIT_EVERY + P.PASS_GAP
            self.log(f"syncing the hub's clones failed: {r}")
            self.git_fail = self.git_fail or now
            if now - self.git_fail > P.GIT_ALERT:
                self.alert(pid, f"The hub cannot sync its code for {(now - self.git_fail) / HOUR:.0f} h: {r}", now)
            self.publish(now)
            return
        self.git_fail = None
        if self.sync_pending:
            if not authorized:
                # A remote check already in flight cannot certify an out-of-band change.
                self.timers["git"] = 0
                self.beat["git"]["incomplete"] = True
                self.publish(now)
                return
            self.sync_pending, self.restart = False, True
        self.clear(pid, now)
        if r["core"]:
            self.log("taskq updated from its origin")
            self.restart = True
        if r["project"]:
            self.log(f"{cfg.project_dir()} fast-forwarded to its origin: starting again in place")
            self.restart = True
        self.publish(now)

    def poll(self, now, *, local_busy=False):
        if self.proc is not None:
            self.check_pass(now)
        if self.git is not None and not self.git.is_alive():
            self.git = None
            self.git_done(now)
        if pending_publication() and not self.commit.is_set() and not self.sync_pending:
            self.sync_pending = True
            self.timers["git"] = 0
        self.read_wakes(now)
        elapsed = now - (self.last_success if self.last_success is not None else self.started)
        if elapsed >= P.PASS_EVERY + P.PASS_SLOW:
            key = P.alert_id("health", "stalled")
            if key not in self.alerts or now >= self.notify_at:
                self.alert(key, f"No valid scheduling decision for {int(elapsed)}s: {self.blocker(now)}", now)
                self.publish(now)
        self.notify(now)
        action = self.select(now, local_busy)
        if action == "publish":
            self.commit.set()
            self.publish(now)
        elif action == "recover":
            self.commit.set()
            self.start_git(now)
        elif action:
            self.start(action, now)
        self.timers_due(now)


def main(argv):
    ap = argparse.ArgumentParser(prog="taskq hub poke", description="ask taskq hub run on this hub for a scheduling pass now")
    ap.add_argument("--wait", action="store_true", help="wait until that pass has run (also while another pass holds the lock), then "
                                                        "print how it ended (exit 1 when it failed)")
    a = ap.parse_args(argv)
    up = C.hub_run()
    if up is None and a.wait:
        print("taskq hub poke: taskq hub run is not up here", file=sys.stderr)
        return 1
    name = HS.poke("poke", "wait") if a.wait else HS.poke("poke")
    if not a.wait:
        print("asked taskq hub run for a pass" if up else "taskq hub run is not up here: the pass runs when it starts")
        return 0
    end, held = time.monotonic() + 2 * P.PASS_MAX + 120, False
    path = receipt(name)
    while time.monotonic() < end:
        try:
            with open(path) as f:
                lp = json.load(f)
            if (not isinstance(lp, dict) or lp.get("names") != [name] or type(lp.get("rc")) is not int
                    or lp.get("mode") != "schedule" or lp["rc"] == P.EXIT["pass_busy"]):
                raise ValueError("invalid or mismatched scheduling receipt")
        except FileNotFoundError:
            last = cfg.hub_run_state().get("last_pass") or {}
            if name in last.get("receipt_errors", []):
                print(f"taskq hub poke: receipt write failed for {name}", file=sys.stderr)
                return 1
            if not held and name in last.get("names", []) and last.get("rc") == P.EXIT["pass_busy"]:
                print("taskq hub poke: another pass holds the lock, waiting for it", file=sys.stderr)
                held = True
        except (OSError, ValueError) as e:
            print(f"taskq hub poke: cannot verify receipt {name}: {e}", file=sys.stderr)
            return 1
        else:
            try:
                os.unlink(path)
            except OSError as e:
                print(f"taskq hub poke: receipt cleanup failed for {name}: {e}", file=sys.stderr)
            error = decision_error(lp["rc"], lp.get("result"))
            print(f"pass (schedule) for {lp.get('why')}: {error or 'done'} in {lp.get('took')} s")
            return 1 if error else 0
        if C.hub_run() is None:
            print("taskq hub poke: taskq hub run stopped before the pass ran", file=sys.stderr)
            return 1
        time.sleep(1)
    print(f"taskq hub poke: timed out waiting for receipt {name}, check the Hub log", file=sys.stderr)
    return 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
