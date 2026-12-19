"""Worker kinds in messages and problem ids, and shell quoting for remote paths."""
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
CORE = os.path.dirname(HERE)  # root of this scheduler code
sys.path.insert(0, os.path.join(CORE, "queue"))
import cfg  # noqa: E402
cfg.use_config()
import proto  # noqa: E402
from common import q  # noqa: E402,F401


def kname(kind):
    return "" if kind == "gpu" else f"{kind.upper()} "


def wname(kind):
    return f"{kname(kind)}worker"


def kkey(kind, *args, wkind="gpu"):
    """Problem id: unchanged for GPU, other kinds get :<kind> appended."""
    return proto.alert_id(kind, *args, None if wkind == "gpu" else wkind)
