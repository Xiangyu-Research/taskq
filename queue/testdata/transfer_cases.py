"""Transfer progress cases for the page tests, made the way the hub makes them: producer events through jobs.merge, read by
hubapi.progress. Prints {case: progress} as JSON for a hub clock of NOW.

    python3 queue/testdata/transfer_cases.py
"""
import json
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import fixture  # noqa: E402

fixture.use()
sys.path.insert(0, os.path.dirname(HERE))
sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(HERE)), "monitor"))
import hubapi  # noqa: E402
import jobs  # noqa: E402

NOW = 1_800_000_000
STARTED = NOW - 600


def stream(began, phase="copying", **row):
    return dict(dict(channel="one", phase=phase, receiving=False, round=0, moved=0, traffic=0, speed=None, average=None,
                     stream_started=NOW + began), **row)


def files(phase, op, **counts):
    return dict(channel="one", phase=phase, op=op, **counts)


def replay(events):
    snap = dict(started=STARTED, model=2)
    for ago, event in events:
        snap = jobs.merge(snap, event, NOW - ago, NOW - ago - 1_700_000_000) or snap
    return hubapi.progress(snap)


CASES = dict(
    copying=[(30, files("checking", "precheck", checked=40, check_total=40)),
             (12, stream(-20, moved=40, traffic=40, total=200)),
             (2, stream(-20, moved=50, traffic=50, total=200, speed=1))],
    growing=[(9, files("checking", "check", checked=10)), (3, files("checking", "check", checked=30)),
             (2, stream(-5, moved=4096, traffic=4096, speed=2048))],
    listed=[(9, files("checking", "check", checked=10)), (1, files("checking", "check", checked=30, check_total=50))],
    final=[(40, stream(-60, moved=100, traffic=100, total=100)),
           (30, stream(-60, phase="finished", moved=100, traffic=100, total=100, confirmed=100, active_seconds=20)),
           (8, files("finalizing", "verify", verified=10, verify_total=58)),
           (3, files("finalizing", "verify", verified=42, verify_total=58))],
    idle=[(6, stream(-10, moved=500, traffic=500, total=2000, speed=100)),
          (1, stream(-10, moved=500, traffic=500, total=2000, speed=0))],
    late=[(90, stream(-120, moved=500, traffic=500, total=2000, speed=100))],
    retry=[(20, stream(-50, moved=10, traffic=10, total=10, speed=5)),
           (15, stream(-50, phase="failed", moved=10, traffic=10, total=10)),
           (2, stream(-10, round=1, moved=8, traffic=8, total=10, speed=4))],
    handoff=[(40, stream(-100, moved=600, traffic=600, total=600)),
             (35, stream(-100, phase="finished", moved=600, traffic=600, total=600, confirmed=600, active_seconds=30)),
             (3, stream(-20, moved=500, traffic=500, total=4000, speed=250))],
    waiting=[(5, dict(channel="one", phase="waiting", waiting="allocation"))],
    queued=[(5, dict(channel="one", phase="waiting", waiting="transfer"))],
    skipped=[(5, files("checking", "precheck", checked=12, check_total=12)), (4, dict(body="none"))],
    linked=[(5, files("checking", "precheck", checked=3, check_total=3)), (4, dict(channel="one", body="links"))],
    relayed=[(40, stream(-60, moved=900, traffic=900, total=900)),
             (35, stream(-60, phase="finished", moved=900, traffic=900, total=900, confirmed=900, active_seconds=20)),
             (20, stream(-20, channel="two", receiving=True, moved=900, traffic=900, total=900)),
             (15, stream(-20, channel="two", phase="finished", receiving=True, moved=900, traffic=900, total=900,
                         confirmed=900, active_seconds=10))],
    published=[(40, files("scanning", "scan", scanned=60)),
               (30, stream(-35, receiving=True, moved=3000, traffic=3000, total=3000)),
               (25, stream(-35, phase="finished", receiving=True, moved=3000, traffic=3000, total=3000, confirmed=3000,
                           active_seconds=10)),
               (20, files("checking", "compare", checked=60, check_total=60)),
               (10, dict(outcome="published"))],
    partial=[(40, files("scanning", "scan", scanned=20)),
             (30, stream(-35, receiving=True, moved=700, traffic=700)),
             (25, stream(-35, phase="finished", receiving=True, moved=700, traffic=700, confirmed=700, active_seconds=7)),
             (10, dict(outcome="partial"))],
    prefetched=[(30, files("checking", "precheck", checked=12, check_total=12)), (28, dict(body="none")),
                (20, stream(-25, phase="preparing", receiving=True, total=1048576)),
                (10, stream(-25, receiving=True, moved=524288, traffic=524288, total=1048576, speed=10)),
                (2, stream(-25, receiving=True, moved=524288, traffic=524288, total=1048576, speed=10))],
    pulled=[(30, files("checking", "precheck", checked=12, check_total=12)), (28, dict(body="none")),
            (20, stream(-25, receiving=True, moved=524288, traffic=524288, total=1048576, speed=10)),
            (10, stream(-25, phase="finished", receiving=True, moved=1048576, traffic=1048576, total=1048576, confirmed=1048576,
                        active_seconds=10))],
    backup_dirs=[(40, stream(-60, moved=600, traffic=600, total=600)),
                 (30, stream(-60, phase="finished", moved=600, traffic=600, total=600, confirmed=600, active_seconds=6)),
                 (20, stream(-25, phase="finished", total=0, confirmed=0, active_seconds=0))],
    empty_pull=[(20, stream(-25, receiving=True, total=0)),
                (10, stream(-25, phase="finished", receiving=True, total=0, active_seconds=0)), (9, dict(body="empty"))],
    all_hits=[(5, files("checking", "precheck", checked=8, check_total=8)), (4, dict(body="none"))],
    clocks=[(30, files("checking", "check", checked=10, check_total=10, batch=100.0)),
            (20, files("checking", "send", checked=2, check_total=2, batch=110.0)),
            (10, files("checking", "recheck", checked=1, check_total=10, batch=102.0)),
            (2, files("checking", "recheck", checked=10, check_total=10, batch=102.0))],
    mirrored=[(20, stream(-25, moved=300, traffic=300, total=300)),
              (10, stream(-25, phase="verifying", moved=300, traffic=300, total=300)),
              (9, stream(-25, phase="finished", moved=300, traffic=300, total=300, confirmed=300, active_seconds=5))],
    verifying=[(20, stream(-25, moved=300, traffic=300, total=300)),
               (2, stream(-25, phase="verifying", moved=300, traffic=300, total=300))],
    parallel=[(10, stream(-25, moved=4096, traffic=4096, speed=100)),
              (2, files("checking", "check", checked=5, check_total=10)),
              (1, stream(-25, moved=4196, traffic=4196, speed=100))],
    reported=[],
)
OLD_DONE = dict(phase="finished", started=STARTED, last=NOW - 3, stream_started=None, moved=None, total=None, round=0,
                sent=8_310_000_000, confirmed=8_310_000_000, traffic_bins=[[29_999_990, "one", False, 8_310_000_000]])
LEGACY = dict(phase="copying", started=STARTED, last=NOW - 3, copied=NOW - 3, stream_started=NOW - 30, moved=50, total=200,
              reused=12, speed=5, round=0, checked=30, check_total=40, sent=50, confirmed=0, waiting=None)

if __name__ == "__main__":
    out = {name: replay(events) for name, events in CASES.items()}
    out["legacy"] = hubapi.progress(LEGACY)
    out["old_done"] = hubapi.progress(OLD_DONE)
    out["now"] = NOW
    print(json.dumps(out))
