#!/usr/bin/env python3
"""Push to the channel configured for the phone (ntfy); each push is also logged as an event (source notify).

    taskq notify [--title T] [--priority P] [--tags X] [--kind K] [--data JSON] <text...>   (reads stdin when no text)

Channel name: in the file proto.PUSH_TOPIC (not in the repo). Server: TASKQ_PUSH_URL (an ntfy server, default proto.PUSH_URL;
https only, except on this machine). Access token: in the file proto.PUSH_TOKEN, sent as Authorization: Bearer when the file
exists (a protected topic: only token holders read or post). TASKQ_PUSH_DETAIL=0: the message says only how many lines there are,
never task names, paths or errors. Title prefix: the name setting in .taskq.toml (default taskq). Its quiet_hours setting:
quiet(), which the pass and the hub loop follow (in those hours only urgent problems are pushed).
"""
import argparse
import json
import os
import sys
import urllib.parse
import urllib.request
from datetime import datetime

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(os.path.dirname(HERE), "queue"))
import cfg  # noqa: E402
import proto  # noqa: E402


def _setting(key):
    """A project setting; a project file that cannot be read -> the default (a broken config must still reach the phone)."""
    try:
        return cfg.setting(key)
    except Exception:  # noqa: BLE001
        from schema import PROJECT_FIELDS
        return PROJECT_FIELDS[key][1]


def quiet_hours():
    """The quiet_hours setting: (start hour, end hour), or None (push at any hour)."""
    return tuple(_setting("quiet_hours") or ()) or None


def quiet(now):
    """Whether now is within the quiet hours: only urgent problems are pushed."""
    q = quiet_hours()
    if not q:
        return False
    a, b = q
    return (now.hour >= a or now.hour < b) if a > b else a <= now.hour < b


def topic_file():
    return proto.site_file(proto.PUSH_TOPIC)


def name():
    return _setting("name")


def push(msg, title=None, priority="default", tags=""):
    topic = open(topic_file()).read().strip()
    base = (os.environ.get("TASKQ_PUSH_URL") or proto.PUSH_URL).rstrip("/")
    u = urllib.parse.urlparse(base)
    if u.scheme != "https" and not (u.scheme == "http" and u.hostname in ("localhost", "127.0.0.1", "::1")):
        raise OSError(f"TASKQ_PUSH_URL {base} is not https (the message and the topic would travel in the clear)")
    if os.environ.get("TASKQ_PUSH_DETAIL") == "0":
        n = msg.count("\n") + 1
        msg = f"{n} item{'s' if n > 1 else ''} need{'' if n > 1 else 's'} attention; details on the hub (taskq problems, taskq events)"
    q = urllib.parse.urlencode({"title": title or f"{name()} job", "priority": priority, "tags": tags})
    head = {}
    tf = proto.site_file(proto.PUSH_TOKEN)
    if os.path.isfile(tf):
        head["Authorization"] = "Bearer " + open(tf).read().strip()
    req = urllib.request.Request(f"{base}/{urllib.parse.quote(topic)}?{q}", data=msg.encode(), method="POST", headers=head)
    urllib.request.urlopen(req, timeout=30).read()


def logged(names, msg, title=None, priority="default", db=None):
    """Log one push by the hub as one event (source notify, kind proto.EV_PUSH): the problem names and the text's first line."""
    import events
    first = next((x.strip() for x in str(msg).splitlines() if x.strip()), "")
    shown = ", ".join(names[:3]) + (f" (+{len(names) - 3} more)" if len(names) > 3 else "")
    events.add("notify", f"pushed {shown}: {first[:200]}" if shown else f"pushed: {first[:200]}", db=db, kind=proto.EV_PUSH,
               data=dict(problems=list(names), title=title, priority=priority))


def recovered(key):
    """Allow the next occurrence of an independent supervisor fault to be reported."""
    import common as C
    try:
        C.changed(key, None)
    except Exception as e:  # noqa: BLE001  supervisor faults include failure to access the state directory
        return f"could not clear notification marker {key}: {e}"


def once(key, msg, now=None, *, urgent=False, identity=True):
    """Independent fallback when no pass can persist alerts. Deduplicate by fault until recovery."""
    import common as C
    if not urgent and quiet(now or datetime.now()):
        return None
    try:
        if not C.changed(key, identity):
            return None
    except Exception:  # noqa: BLE001  a broken state directory must not hide a failure
        pass
    try:
        push(msg, priority="high", tags="rotating_light" if urgent else "warning")
    except Exception as e:  # noqa: BLE001
        reset = recovered(key)
        return f"push failed: {e}" + (f" ({reset})" if reset else "")
    try:
        logged([key], msg, priority="high")
    except Exception as e:  # noqa: BLE001
        return f"push sent but local logging failed: {e}"
    return None


def main(argv):
    ap = argparse.ArgumentParser(prog="taskq notify", description="Push a message to the phone (ntfy) and log it in the event log")
    ap.add_argument("text", nargs="*", help="message (reads stdin when omitted)")
    ap.add_argument("--title", help="default '<name> job'")
    ap.add_argument("--priority", default="default", help="ntfy priority: min, low, default, high, urgent")
    ap.add_argument("--tags", default="", help="ntfy tags, comma separated")
    ap.add_argument("--kind", help="event kind to log it as (optional)")
    ap.add_argument("--data", help="JSON object stored with the event (e.g. numbers the next report compares against)")
    a = ap.parse_intermixed_args(argv)  # text on both sides of options (plain parse_args before Python 3.13 rejects the part after)
    text = " ".join(a.text).strip()
    if not a.text and not sys.stdin.isatty():
        text = sys.stdin.read().strip()
    if not text:
        print("taskq notify: no text", file=sys.stderr)
        return 2
    try:
        extra = json.loads(a.data) if a.data else {}
    except ValueError as e:
        print(f"taskq notify: --data: {e}", file=sys.stderr)
        return 2
    if not isinstance(extra, dict):
        print("taskq notify: --data must be a JSON object", file=sys.stderr)
        return 2
    data = dict(extra, title=a.title or f"{name()} job", priority=a.priority)
    import db as D
    if cfg.refuse_in_task("notify", D.path()):
        return proto.EXIT["no_queue"]
    try:
        push(text, title=a.title, priority=a.priority, tags=a.tags)
    except OSError as e:
        print(f"taskq notify: push failed: {e}", file=sys.stderr)
        return 1
    import events
    events.add("notify", text, kind=a.kind, data=data)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
