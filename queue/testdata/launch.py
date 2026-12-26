"""Run an isolated staged command with an actual queue row, lease and inherited worker descriptors."""
import json
import os
from pathlib import Path
import sys
import tempfile
import time

import fixture
sys.path.insert(0, os.path.dirname(fixture.FIX))
import qstore  # noqa: E402

data = Path(os.environ["TASKQ_DATA"])
assert data.name == "data"
root = data.parent
queue = root / "queue"
spec = json.loads(sys.argv[1])
key, added = spec["key"], time.time()
permit = dict(worker="test-launch", token=os.urandom(16).hex())
store = qstore.FileStore(str(queue))
store.write_tasks([dict(key=key, order=1, nice=0, added=added, spec=spec)])
store.claim_drop(key)
assert store.claim_new(key, dict(permit, beat=added))
if (data / spec["out"]).is_dir() and not (data / spec["out"]).is_symlink():
    fixture.delivered(root, spec["out"], added)
with tempfile.TemporaryFile("w+") as lease, tempfile.TemporaryFile("w+") as session:
    json.dump(permit, lease)
    lease.seek(0)
    for fd in (lease, session):
        os.set_inheritable(fd.fileno(), True)
    os.environ.update(TASKQ_ROOT=str(root), TASKQ_DIR=str(queue), TASKQ_QSTORE="files",
                      TASKQ_LAUNCH_FD=str(lease.fileno()), TASKQ_SESSION_FD=str(session.fileno()))
    os.execlp("bash", "bash", sys.argv[2], "--spec", sys.argv[1])
