"""Settings and the names of everything this demo owns.

One demo identifier scopes every resource: the two repositories, their B2
prefix, the Dataset, the reader principal and the local cache. The default is
stable, so a second run finds and reuses what the first one made. Set
ROBOTICS_DEMO_ID to run a second, independent copy against the same bucket.
"""

from __future__ import annotations

import os
import re
from dataclasses import dataclass
from pathlib import Path

DEFAULT_DEMO_ID = "robotics-b2-demo"
# Prefixes in the bucket that belong to something else: the dog-image sample
# and the Datasets backing storage configured in docker-compose.yml.
RESERVED_PREFIXES = ("datasets", "backblaze-b2-demo")
SAMPLE_ACCESS_KEY = "AKIAIOSFOLKFSSAMPLES"
SAMPLE_SECRET_KEY = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"


@dataclass(frozen=True)
class Config:
    demo_id: str
    lakefs_endpoint: str
    lakefs_ui: str
    access_key: str
    secret_key: str
    b2_region: str | None
    b2_bucket: str | None
    b2_key_id: str | None
    b2_app_key: str | None
    work_dir: Path

    # ---- names derived from the demo id ---------------------------------- #
    @property
    def source_repo(self) -> str:
        return f"{self.demo_id}-fleet"

    @property
    def results_repo(self) -> str:
        return f"{self.demo_id}-results"

    @property
    def dataset(self) -> str:
        return f"{self.demo_id}-eval"

    @property
    def reader_user(self) -> str:
        return f"{self.demo_id}-reader"

    @property
    def reader_policy(self) -> str:
        return f"{self.demo_id}-dataset-reader"

    @property
    def b2_prefix(self) -> str:
        return f"{self.demo_id}/"

    @property
    def b2_endpoint(self) -> str | None:
        return f"https://s3.{self.b2_region}.backblazeb2.com" if self.b2_region else None

    @property
    def ownership_tag(self) -> str:
        return f"[demo:{self.demo_id}]"

    # ---- local, disposable directories ------------------------------------ #
    @property
    def capture_dir(self) -> Path:
        return self.work_dir / "capture"

    @property
    def cache_dir(self) -> Path:
        return self.work_dir / "cache"

    @property
    def state_dir(self) -> Path:
        # Holds the reader principal's secret. Outside the repository and never printed.
        return self.work_dir / "state"

    def ui(self, path: str) -> str:
        return f"{self.lakefs_ui.rstrip('/')}{path}"


def validate_demo_id(demo_id: str) -> str:
    if not re.fullmatch(r"[a-z0-9][a-z0-9-]{2,30}[a-z0-9]", demo_id):
        raise ValueError("ROBOTICS_DEMO_ID must be 4-32 characters of a-z, 0-9 and '-'")
    for reserved in RESERVED_PREFIXES:
        if demo_id == reserved or demo_id.startswith(reserved + "-") or demo_id.startswith(reserved + "/"):
            raise ValueError(f"ROBOTICS_DEMO_ID may not reuse the reserved prefix '{reserved}'")
    return demo_id


def load(env=os.environ) -> Config:
    return Config(
        demo_id=validate_demo_id(env.get("ROBOTICS_DEMO_ID", DEFAULT_DEMO_ID)),
        lakefs_endpoint=env.get("LAKEFS_ENDPOINT", "http://lakefs:8000"),
        lakefs_ui=env.get("LAKEFS_UI_URL", "http://127.0.0.1:8085"),
        access_key=env.get("LAKEFS_ACCESS_KEY_ID", SAMPLE_ACCESS_KEY),
        secret_key=env.get("LAKEFS_SECRET_ACCESS_KEY", SAMPLE_SECRET_KEY),
        b2_region=env.get("B2_REGION") or None,
        b2_bucket=env.get("B2_BUCKET") or None,
        b2_key_id=env.get("B2_KEY_ID") or None,
        b2_app_key=env.get("B2_APP_KEY") or None,
        work_dir=Path(env.get("ROBOTICS_WORK_DIR", str(Path.home() / ".cache" / "robotics-b2-demo"))),
    )


def redact_bucket(text: str, bucket: str | None) -> str:
    if not bucket:
        return text
    shown = bucket[:3] + "…" if len(bucket) > 4 else "…"
    return text.replace(bucket, shown)
