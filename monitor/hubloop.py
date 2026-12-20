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
import threading
import time
import urllib.request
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
             for label, change in (("core", core), ("project", app))}
    C.write_json(publication_path(), entry, mode=0o600)
    sync_publication_dir()
    return entry


def read_publication(repo):
    try:
        with open(publication_path(), encoding="utf-8") as file:
            data = json.load(file)
        if not isinstance(data, dict) or set(data) != {"core", "project"}:
            raise ValueError("missing revision pair")
        for label, root in (("core", CORE), ("project", repo)):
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


def validate_publication(repo):
    entry = read_publication(repo)
    if not entry:
        return None
    with project.update_lock(CORE), project.update_lock(repo):
        if read_publication(repo) != entry or any(project._git(r["root"], "rev-parse", "HEAD") != r["target"]
                                                for r in entry.values()):
            raise project.PublicationError("the recorded Hub revision pair is not yet live")
        project.preflight(CORE, repo, hub=True)
    return entry


def clear_publication(repo, entry):
    # Called on the supervisor thread. A competing updater leaves the journal pending for the next retry.
    with project.update_lock(CORE, wait=False), project.update_lock(repo, wait=False):
        if read_publication(repo) != entry or any(project._git(r["root"], "rev-parse", "HEAD") != r["target"]
                                                for r in entry.values()):
            raise project.PublicationError("the checked Hub revision pair changed before completion")
        os.unlink(publication_path())
        sync_publication_dir()


def git_sync(repo=None, *, cancelling=lambda: False):
    """Check the candidate core/project together before either is visible to a pass."""
    moved = False
    read_publication(repo)
    if repo and os.path.exists(os.path.join(repo, ".git")) and not os.path.samefile(repo, CORE):
        with project.prepare(CORE, tries=5) as core, project.prepare(repo) as app:
            if cancelling():
                raise RuntimeError("Hub stopped before publishing checkout updates")
            if core.changed or app.changed:
                project.preflight(core.preview, app.preview, hub=True)
                app.check()  # recheck both before recording and making the first live change
                core.check()
                write_publication(core, app)
            if cancelling():
                raise RuntimeError("Hub stopped before publishing checkout updates")
            before, after = core.publish()
            if cancelling():
                raise project.PublicationError("Hub stopped while publishing checkout updates")
            app.publish()
            moved = app.changed
    else:
        if cancelling():
            raise RuntimeError("Hub stopped before publishing checkout updates")
        before, after = project.fast_forward(CORE, tries=5, hub=True, repo=repo, cancelling=cancelling)
    if before != after:
        try:
            subprocess.run(["bash", os.path.join(CORE, "skills", "link.sh")], capture_output=True, timeout=10, check=True)
        except (OSError, subprocess.SubprocessError) as e:
            print(f"taskq updated; optional skill links could not be refreshed: {e}", file=sys.stderr)
    return dict(core=before != after, project=moved)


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
        return subprocess.run(["git", "-C", root, "merge-base", "--is-ancestor", commit, "HEAD"], capture_output=True, timeout=60).returncode == 0

    if has():
        return
    if cfg.hub_run() is None:
        raise RuntimeError(f"the hub's clone does not have {commit[:12]}, and taskq hub run, which syncs it, is not up")
    asked = time.time()
    HS.poke("git")
    lo = cfg.hub_run_state().get("loop") or {}
    busy = lo.get("state") == "pass" and lo.get("since")
    when = f"once the pass running since {datetime.fromtimestamp(lo['since']):%H:%M} ends" if busy else "now"
    print(f"taskq: waiting for the hub's clone to reach {commit[:12]} (taskq hub run syncs it {when}; at most {P.GIT_WAIT // 60} min)",
          file=sys.stderr)
    end = asked + P.GIT_WAIT
    while time.time() < end:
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


class Loop:
    """beat: hub-run.json's dict (loop, last_pass and timers are this loop's); save(): write it; prev: the file as the last hub
    run left it (its timers carry on)."""

    def __init__(self, beat, save, log, now, prev=None, timers=TIMERS):
        self.beat, self.save, self.log, self.enabled = beat, save, log, set(timers)
        self.started, self.busy = now, 0.0
        self.pass_cmd = taskq("internal", "pass")
        self.dirty, self.wakes = {"start of taskq hub run": now}, {}
        self.proc = self.git = self.eta = None
        self.last_start = self.last_end = self.retry_at = 0.0
        self.last_success = self.lock_since = None
        self.waiting = {}
        self.hints = {}
        self.next_hints = {}
        self.progress_sites = []
        self.fails, self.running = 0, 0
        self.spawn_failures, self.spawn_after = 0, 0.0
        self.maintenance_retry = {}
        self.git_fail = self.git_result = None
        self.sync_pending = pending_publication() or bool(((prev or {}).get("git") or {}).get("incomplete"))
        self.git_cancelled, self.checked_publication = False, None
        previous = (prev or {}).get("loop") or {}
        self.git_start = 0.0
        self.carried = list(previous.get("pending_wakes") or ())
        self.wake_cleanup = set(previous.get("wake_cleanup") or ())
        self.cleanup_after = 0.0
        self.alerts, self.restart = dict(previous.get("alerts") or {}), False
        self.timers = {k: v for k, v in ((prev or {}).get("timers") or {}).items() if k in TIMERS}
        if self.sync_pending:
            self.timers["git"] = 0
        beat.update(timers=self.timers, last_pass=(prev or {}).get("last_pass"), git=(prev or {}).get("git"))
        self.publish(now)

    def blocked(self):
        """The checkout may change until the Git result has been consumed and any restart completed."""
        return self.restart or self.sync_pending or self.git is not None or pending_publication()

    def children(self):
        # Git owns subprocesses in another thread. Defer all reaping until it joins.
        if self.git is not None:
            return None
        return {self.proc["p"].pid} if self.proc else set()

    def publish(self, now):
        self.beat["loop"] = dict(state="pass" if self.proc else "idle", since=int(self.proc["start"]) if self.proc else int(self.last_end),
                                 dirty=sorted(self.dirty, key=self.dirty.get), next=int(self.last_start + P.PASS_EVERY),
                                 fails=self.fails, retry_at=int(max(self.retry_at, self.spawn_after)) or None,
                                 maintenance={mode: dict(fails=fails, retry_at=int(at)) for mode, (fails, at) in self.maintenance_retry.items()},
                                 last_success=self.last_success, lock_since=self.lock_since,
                                 pending_wakes=sorted(set(self.carried) | set((self.proc or {}).get("names", ()))),
                                 wake_cleanup=sorted(self.wake_cleanup),
                                 busy=round(self.busy / max(now - self.started, 1), 3), alerts=dict(self.alerts))
        self.save()

    def alert(self, pid, text, now):
        if self.alerts.get(pid) != text:
            self.alerts[pid] = text
            self.dirty.setdefault(f"loop alert {pid}", now)

        # The pass that normally sends notifications may itself be unable to start.
        if error := PU.once(pid, text, datetime.fromtimestamp(now)):
            self.log(error)

    def clear(self, pid, now):
        if self.alerts.pop(pid, None) is not None:
            PU.recovered(pid)
            self.dirty.setdefault(f"loop alert {pid} cleared", now)

    def remove_wake(self, name, now):
        try:
            os.unlink(os.path.join(cfg.state(P.WAKE), name))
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
        try:
            names = set(os.listdir(cfg.state(P.WAKE)))
        except OSError:
            return
        previous = self.wake_cleanup.copy()
        self.wake_cleanup.intersection_update(names)
        consumed = self.wake_cleanup | set(self.carried) | set((self.proc or {}).get("names", ()))
        for n in sorted(names):
            if n in consumed:
                if now >= self.cleanup_after:
                    self.remove_wake(n, now)
                continue
            if n in self.wakes:
                continue
            kind, _, rest = n.partition(".")
            words = rest.rpartition(".")[0]
            if kind == "git":
                self.timers["git"] = 0
                self.remove_wake(n, now)
                continue
            self.wakes[n] = kind
            self.dirty.setdefault(WHY[kind].format(words.replace("-", " ")) if kind in WHY else n, now)
        if previous != self.wake_cleanup:
            self.publish(now)

    def due_timer(self, name, every, now):
        return name in self.enabled and now - self.timers.get(name, 0) >= every

    def start(self, mode, now):
        reasons, names, why = {}, [], {"progress": "progress timer", "housekeep": "daily upkeep"}.get(mode)
        if mode == "schedule":
            reasons, names = dict(self.dirty), sorted(set(self.wakes) | set(self.carried))
            why = ", ".join(sorted(reasons, key=reasons.get))[:600] or f"{P.PASS_EVERY // 60} min since the last pass"
        args = self.pass_cmd + ["--why", why] + ([f"--{mode}"] if mode != "schedule" else [])
        if mode == "progress":
            args.extend(self.progress_sites)
        try:
            p = subprocess.Popen(args, stdin=subprocess.DEVNULL, start_new_session=True, env=env())
        except OSError as e:
            self.spawn_failures += 1
            delay = pass_delay(self.spawn_failures)
            self.spawn_after = now + delay
            msg = f"could not start {mode} pass: {e.strerror or str(e)}; retrying"
            self.alert(P.alert_id("health", "pass-start"), msg, now)
            self.log(msg)
            self.publish(now)
            return
        self.spawn_failures, self.spawn_after = 0, 0.0
        self.proc = dict(p=p, start=now, why=why, mode=mode, names=names, reasons=reasons)
        self.log(f"pass ({mode}): {why}")
        if mode == "schedule":
            self.wakes, self.dirty, self.last_start, self.carried = {}, {}, now, []
        self.clear(P.alert_id("health", "pass-start"), now)
        self.publish(now)  # Persist this process's wake obligations before removing the files.
        for n in names:
            self.remove_wake(n, now)
        if self.wake_cleanup:
            self.publish(now)

    def stop_pass(self):
        """Reap only this loop's scheduling session, never detached worker jobs."""
        if self.proc:
            if not kill(self.proc["p"]):
                self.log("pass child still awaiting reap after KILL")
                return
            self.proc = None

    def check_pass(self, now):
        pr = self.proc
        rc = pr["p"].poll()
        took = now - pr["start"]
        if pr.get("killed"):
            if rc is None:
                return  # still waiting for the kernel to reap it; never overlap a second pass
            rc = "killed"
        elif rc is None:
            if took <= P.PASS_MAX:
                return
            pr["killed"] = True
            reaped = kill(pr["p"])
            rc = "killed"
            msg = f"A scheduling pass ran longer than {P.PASS_MAX // 60} min and was stopped (it ran for: {pr['why'][:200]})"
            self.log(msg)
            err = PU.once("pass_killed", msg, datetime.fromtimestamp(now))
            if err:
                self.log(err)
            if not reaped:
                self.log("pass child still awaiting reap after KILL")
                return
        self.proc, self.last_end = None, now
        self.busy += took
        if rc == P.EXIT["pass_busy"]:
            if self.lock_since is None:
                self.lock_since = pr["start"]
        else:
            self.lock_since = None
        mode = pr["mode"]
        if rc == 0:
            if mode == "schedule":
                self.fails, self.retry_at = 0, 0.0
                self.last_success = now
                PU.recovered("pass_killed")
                self.read_meta()
            else:
                self.maintenance_retry.pop(mode, None)
                self.waiting.pop(mode, None)
                if mode == "progress":
                    self.hints = self.next_hints
                if mode != "progress" or not self.progress_sites:
                    self.timers[mode] = pr["start"]
        else:
            if pr["mode"] == "schedule":
                self.last_start = 0  # also retry periodic passes with no wake files
            for r, t in pr["reasons"].items():
                self.dirty.setdefault(r, t)
            if rc == P.EXIT["pass_busy"]:
                self.carried += pr["names"]
                self.log("another pass holds the lock (taskq self migrate?): trying again shortly")
            else:
                if mode == "schedule":
                    self.fails += 1
                    wait = pass_delay(self.fails)
                    self.retry_at = now + wait
                else:
                    failures = self.maintenance_retry.get(mode, (0, 0))[0] + 1
                    wait = pass_delay(failures)
                    self.maintenance_retry[mode] = (failures, now + wait)
                    self.waiting[mode] = now  # A failed attempt yields the next equal-priority turn.
                self.log(f"pass ({mode}) ended with {rc} after {took:.0f} s: again in {wait:.0f} s")
        self.beat["last_pass"] = dict(mode=pr["mode"], why=pr["why"], names=pr["names"], start=int(pr["start"]), took=round(took),
                                      rc=rc)
        self.log(f"pass ({pr['mode']}) done in {took:.0f} s" + ("" if rc == 0 else f", exit {rc}"))
        self.publish(now)

    def read_meta(self):
        import db as D
        running = 0
        try:
            with D.reader() as db:
                running = D.get_meta(db, "pass_running", 0)
        except Exception as e:  # noqa: BLE001
            self.log(f"the running tasks' count not read: {e}")
        self.running = running or 0

    def maybe_start(self, now):
        poke = "poke" in self.wakes.values()
        if self.git is not None or now < self.spawn_after:
            return
        can_schedule = now >= self.retry_at or poke
        # A user change can run on the next poll, even just after a successful pass.
        # A busy pass lock still needs the gap, including under a stream of new commands.
        due = ["housekeep"] if self.due_timer("housekeep", P.HOUSEKEEP_EVERY, now) else []
        urgent = poke or "cmd" in self.wakes.values()
        last = self.beat["last_pass"] or {}
        gap = now - self.last_end
        if last.get("rc") == P.EXIT["pass_busy"] and gap < P.PASS_GAP:
            return
        if self.running and "progress" in self.enabled:
            import agent_box
            self.next_hints = agent_box.change_hints()
            self.progress_sites = sorted(n for n, value in self.next_hints.items() if self.hints.get(n) != value)
            if self.due_timer("progress", P.PROGRESS_EVERY, now):
                self.progress_sites = []
                due.append("progress")
            elif self.progress_sites:
                due.append("progress")
            else:
                self.hints = self.next_hints
        self.waiting = {mode: self.waiting.get(mode, now) for mode in due}
        # A short observation must not delay a pending schedule, nor can it consume its wakes.
        schedule_due = can_schedule and (urgent or (self.dirty and now - min(self.dirty.values()) >= P.DEBOUNCE)
                                         or now - self.last_start >= P.PASS_EVERY)
        if schedule_due and not urgent and last.get("mode") != "progress" and gap < P.PASS_GAP:
            return
        eligible = (m for m in self.waiting if self.maintenance_retry.get(m, (0, 0))[1] <= now
                    and gap >= (min(P.PASS_GAP, P.PROGRESS_GAP) if m == "progress" else P.PASS_GAP))
        oldest = min(eligible, key=self.waiting.get, default=None)
        # Alternate overdue maintenance with scheduling under sustained load.
        if (oldest and now - self.waiting[oldest] >= P.PASS_EVERY
                and (self.beat["last_pass"] or {}).get("mode") == "schedule"):
            self.start(oldest, now)
        elif schedule_due:
            self.start("schedule", now)
        elif oldest:
            self.start(oldest, now)

    def timers_due(self, now):
        healthy = (self.fails == 0 and self.spawn_failures == 0 and self.last_success is not None and now - self.last_success <= P.PASS_EVERY + P.PASS_SLOW
                   and (self.lock_since is None or now - self.lock_since < P.PASS_SLOW)
                   and not (self.proc and now - self.proc["start"] > P.PASS_SLOW))
        if (healthy and not self.blocked()
                and self.due_timer("heartbeat", P.HEARTBEAT_EVERY, now)):
            self.timers["heartbeat"] = now
            threading.Thread(target=self._heartbeat, daemon=True).start()
        if (healthy and not self.blocked() and (self.eta is None or not self.eta.is_alive())
                and self.due_timer("eta", P.ETA_EVERY, now)):
            self.timers["eta"] = now
            self.eta = threading.Thread(target=self._eta, daemon=True)
            self.eta.start()
        if self.git is not None and not self.git.is_alive():
            self.git = None
            self.git_done(now)
            # Always return a turn to scheduling before another explicit git wake.
            return
        if self.restart and not (self.sync_pending or pending_publication()):
            return
        if self.git is None and self.proc is None and self.due_timer("git", P.GIT_EVERY, now):
            self.timers["git"] = self.git_start = now
            self.git_result, self.checked_publication = None, None
            self.git = threading.Thread(target=self._git, daemon=True)
            self.git.start()

    def _heartbeat(self):
        try:
            heartbeat()
        except Exception as e:  # noqa: BLE001
            self.log(f"heartbeat failed: {e}")

    def _eta(self):
        try:
            if not predicting():
                return
            r = subprocess.run(taskq("site", "eta"), stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True,
                               timeout=P.ETA_TIMEOUT, start_new_session=True)
            if r.returncode:
                self.log(f"taskq site eta failed: {(r.stderr.strip().splitlines() or [''])[-1][:300]}")
        except Exception as e:  # noqa: BLE001
            self.log(f"taskq site eta failed: {e}")

    def stop_git(self):
        self.git_cancelled = True
        if self.git is not None:
            self.git.join(timeout=2)

    def _git(self):
        try:
            repo = None if cfg.standalone() else cfg.project_dir()
            self.git_result = git_sync(repo, cancelling=lambda: self.git_cancelled)
            if entry := validate_publication(repo):
                self.checked_publication = (repo, entry)
            elif self.sync_pending:
                # Records from an older release can indicate an interruption without the durable pair.
                project.preflight(CORE, repo, hub=True)
        except Exception as e:  # noqa: BLE001
            self.git_result = e

    def git_done(self, now):
        if self.timers.get("git") != 0:  # preserve a git wake arriving mid-update
            self.timers["git"] = now
        r, pid = self.git_result, P.alert_id("health", "git")
        failed = isinstance(r, Exception) or r is None
        if not failed and self.checked_publication is not None:
            try:
                clear_publication(*self.checked_publication)
            except (RuntimeError, OSError) as err:
                r, failed = err, True
            self.checked_publication = None
        self.beat["git"] = dict(start=round(self.git_start, 3), end=round(now, 3), error=str(r)[-300:] if failed else None)
        if failed:
            if self.sync_pending or pending_publication() or isinstance(r, project.PublicationError):
                self.sync_pending = self.beat["git"]["incomplete"] = True
                self.log("interrupted update; pausing passes until both checkouts have been verified")
            self.log(f"syncing the hub's clones failed: {r}")
            self.git_fail = self.git_fail or now
            if now - self.git_fail > P.GIT_ALERT:
                self.alert(pid, f"The hub cannot sync its code for {(now - self.git_fail) / HOUR:.0f} h: {r}", now)
            self.publish(now)
            return
        self.git_fail = None
        if self.sync_pending:
            self.sync_pending, self.restart = False, True
        self.clear(pid, now)
        if r["core"]:
            self.log("taskq updated from its origin")
            self.restart = True
        if r["project"]:
            self.log(f"{cfg.project_dir()} fast-forwarded to its origin: starting again in place")
            self.restart = True
        self.publish(now)

    def poll(self, now, *, allow_start=True):
        """One tick at time now. An in-flight site setup lets existing work finish without starting another child."""
        self.read_wakes(now)
        if self.proc is not None:
            self.check_pass(now)
        elif allow_start and not self.blocked():  # Git can still retry
            self.maybe_start(now)
        if allow_start:
            self.timers_due(now)


def main(argv):
    ap = argparse.ArgumentParser(prog="taskq hub poke", description="ask taskq hub run on this hub for a scheduling pass now")
    ap.add_argument("--wait", action="store_true", help="wait until that pass has run (also while another pass holds the lock), then "
                                                        "print how it ended (exit 1 when it failed)")
    a = ap.parse_args(argv)
    up = cfg.hub_run()
    if up is None and a.wait:
        print("taskq hub poke: taskq hub run is not up here", file=sys.stderr)
        return 1
    name = HS.poke("poke")
    if not a.wait:
        print("asked taskq hub run for a pass" if up else "taskq hub run is not up here: the pass runs when it starts")
        return 0
    end, held = time.time() + 2 * P.PASS_MAX + 120, False
    while time.time() < end:
        lp = cfg.hub_run_state().get("last_pass") or {}
        if name in (lp.get("names") or []) and lp.get("rc") == P.EXIT["pass_busy"]:
            if not held:
                print("taskq hub poke: another pass holds the lock; waiting for it", file=sys.stderr)
            held = True
        elif name in (lp.get("names") or []):
            print(f"pass ({lp['mode']}) for {lp['why']}: {'done' if lp['rc'] == 0 else 'ended with ' + str(lp['rc'])} in {lp['took']} s")
            return 0 if lp["rc"] == 0 else 1
        if cfg.hub_run() is None:
            print("taskq hub poke: taskq hub run stopped before the pass ran", file=sys.stderr)
            return 1
        time.sleep(1)
    print("taskq hub poke: no pass ran in time", file=sys.stderr)
    return 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
