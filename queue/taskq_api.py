"""Shared helpers for transfer operations and plugins.

  RelayError            input or output check failed
  walk(p)               files under dir p (relative to p, following symlinks), sorted
  sha256(p)             sha256 of a file
  REPO                  the user's repo root (relative paths in task commands are relative to it)
  rel(*parts)           path of a scheduler file relative to REPO
Standard library plus cfg.py and common.py only."""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import cfg as _cfg  # noqa: E402
import common as C  # noqa: E402

REPO = _cfg.REPO
rel = _cfg.rel


REQUIRED = object()


class RelayError(Exception):
    pass


def walk(p):
    """Files under dir p (relative to p, following symlinks), sorted."""
    try:
        return sorted(os.path.relpath(path, p) for path, _ in C.source_files(p))
    except OSError as e:
        raise RelayError(f"cannot inventory {p}: {e}") from None


def sha256(p):
    return C.sha256(p)
