"""Small shared helpers (standard library only)."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path


def sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def canonical_json(obj) -> bytes:
    """A stable byte form for hashing: sorted keys, no whitespace."""
    return json.dumps(obj, sort_keys=True, separators=(",", ":")).encode()


def source_hash(files=("fixture.py", "gif.py", "features.py", "models.py", "scoring.py")) -> str:
    """Hash of the code that turns inputs into predictions and scores."""
    here = Path(__file__).parent
    h = hashlib.sha256()
    for name in files:
        h.update(name.encode() + b"\0" + (here / name).read_bytes() + b"\0")
    return h.hexdigest()


class IntegrityError(RuntimeError):
    """A recorded reference or hash no longer matches what lakeFS returns."""
