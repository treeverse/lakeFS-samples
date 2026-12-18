"""lakeFS and Backblaze B2 access.

All writes go through lakeFS. B2 is used directly only for read-only checks
under this demo's own prefix, to prove where the bytes physically live.
"""

from __future__ import annotations

import json
import re
import warnings
from datetime import datetime, timezone

import lakefs
import lakefs_enterprise_sdk as ent
from lakefs.exceptions import ConflictException, NotFoundException, ForbiddenException, NotAuthorizedException
from lakefs_enterprise_sdk.exceptions import ApiException

from .config import Config, redact_bucket
from .util import IntegrityError, sha256_hex

# The Datasets API is marked experimental and warns on every call.
warnings.filterwarnings("ignore", category=FutureWarning)

OWNER_MARKER = ".demo/owner.json"


class OwnershipError(RuntimeError):
    """A resource with this demo's name exists but was not created by this demo."""


# --------------------------------------------------------------------------- #
# Clients
# --------------------------------------------------------------------------- #

def client(cfg: Config, access_key: str | None = None, secret_key: str | None = None) -> lakefs.Client:
    return lakefs.Client(host=cfg.lakefs_endpoint, username=access_key or cfg.access_key,
                         password=secret_key or cfg.secret_key)


def ent_client(cfg: Config) -> ent.ApiClient:
    conf = ent.Configuration(host=f"{cfg.lakefs_endpoint}/api/v1", username=cfg.access_key,
                             password=cfg.secret_key)
    return ent.ApiClient(conf)


def datasets_api(cfg: Config) -> ent.DatasetsApi:
    return ent.DatasetsApi(ent_client(cfg))


def auth_api(cfg: Config) -> ent.AuthApi:
    return ent.AuthApi(ent_client(cfg))


def b2_client(cfg: Config):
    import boto3
    import botocore

    if not (cfg.b2_region and cfg.b2_bucket and cfg.b2_key_id and cfg.b2_app_key):
        raise RuntimeError("B2_REGION, B2_BUCKET, B2_KEY_ID and B2_APP_KEY must be set")
    return boto3.client(
        "s3", endpoint_url=cfg.b2_endpoint, region_name=cfg.b2_region,
        aws_access_key_id=cfg.b2_key_id, aws_secret_access_key=cfg.b2_app_key,
        config=botocore.config.Config(s3={"addressing_style": "path"}))


def server_version(cfg: Config) -> str:
    return client(cfg).version


# --------------------------------------------------------------------------- #
# Repositories, with an ownership check before anything is reused
# --------------------------------------------------------------------------- #

def _namespace_prefix(cfg: Config, kind: str) -> str:
    return f"s3://{cfg.b2_bucket}/{cfg.b2_prefix}{kind}"


def ensure_repo(cfg: Config, name: str, kind: str) -> tuple[lakefs.Repository, bool]:
    """Return (repository, created). Refuses to adopt a repository it did not create."""
    cl = client(cfg)
    repo = lakefs.Repository(name, client=cl)
    try:
        props = repo.properties
    except NotFoundException:
        props = None
    if props is not None:
        check_repo_ownership(cfg, repo, kind)
        return repo, False

    # A fresh namespace per creation: lakeFS will not create a repository on a
    # namespace that an earlier, deleted repository used.
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
    namespace = f"{_namespace_prefix(cfg, kind)}-{stamp}"
    key_prefix = namespace.split("/", 3)[3] + "/"
    listing = b2_client(cfg).list_objects_v2(Bucket=cfg.b2_bucket, Prefix=key_prefix, MaxKeys=1)
    if listing.get("KeyCount", 0):
        raise OwnershipError(f"B2 prefix {redact_bucket(namespace, cfg.b2_bucket)} is not empty")
    repo.create(storage_namespace=namespace, default_branch="main")
    marker = {"demo_id": cfg.demo_id, "kind": kind, "created_at": stamp,
              "note": "Created by the lakeFS + Backblaze B2 robotics sample. Synthetic data only."}
    main = repo.branch("main")
    main.object(OWNER_MARKER).upload(data=json.dumps(marker, indent=2) + "\n", mode="w",
                                     pre_sign=False, content_type="application/json")
    main.commit(message=f"Claim repository for demo {cfg.demo_id}", metadata={"demo_id": cfg.demo_id})
    return repo, True


def check_repo_ownership(cfg: Config, repo: lakefs.Repository, kind: str) -> None:
    namespace = repo.properties.storage_namespace
    if not namespace.startswith(_namespace_prefix(cfg, kind) + "-"):
        raise OwnershipError(
            f"repository '{repo.id}' exists with storage namespace "
            f"{redact_bucket(namespace, cfg.b2_bucket)}, which this demo did not create")
    try:
        marker = json.loads(read(cfg, repo.id, "main", OWNER_MARKER))
    except NotFoundException:
        raise OwnershipError(f"repository '{repo.id}' has no {OWNER_MARKER} ownership marker") from None
    if marker.get("demo_id") != cfg.demo_id:
        raise OwnershipError(f"repository '{repo.id}' belongs to demo '{marker.get('demo_id')}'")


def repo_exists(cfg: Config, name: str) -> bool:
    try:
        lakefs.Repository(name, client=client(cfg)).properties
        return True
    except NotFoundException:
        return False


# --------------------------------------------------------------------------- #
# Objects
# --------------------------------------------------------------------------- #

# Every object read through lakeFS is a download from B2 (a B2 "Class B" transaction).
# Within one process, reads of immutable references - a full commit ID or a Dataset
# version vN - are cached, so a notebook run does not download the same bytes twice.
# Reads as another principal (permission checks) and replays always go to lakeFS.
_IMMUTABLE = re.compile(r"[0-9a-f]{64}|v\d+")
_cache: dict[tuple[str, str, str], bytes] = {}
READ_STATS = {"lakefs_reads": 0, "cache_hits": 0}


def read(cfg: Config, repo: str, ref: str, path: str, cl: lakefs.Client | None = None,
         fresh: bool = False) -> bytes:
    """Read an object. `repo` may be a repository or a Dataset name, `ref` a commit, tag or vN."""
    key = (repo, ref, path)
    cacheable = cl is None and not fresh and _IMMUTABLE.fullmatch(ref) is not None
    if cacheable and key in _cache:
        READ_STATS["cache_hits"] += 1
        return _cache[key]
    obj = lakefs.Repository(repo, client=cl or client(cfg)).ref(ref).object(path)
    with obj.reader(mode="rb", pre_sign=False) as f:
        data = f.read()
    READ_STATS["lakefs_reads"] += 1
    if cacheable:
        _cache[key] = data
    return data


def clear_read_cache() -> None:
    _cache.clear()


def stat(cfg: Config, repo: str, ref: str, path: str):
    return lakefs.Repository(repo, client=client(cfg)).ref(ref).object(path).stat(pre_sign=False)


def upload_if_changed(branch: lakefs.Branch, path: str, data: bytes, sha: str, content_type: str) -> bool:
    """Upload unless the branch already holds this exact content. Returns True if uploaded."""
    obj = branch.object(path)
    try:
        info = obj.stat()
        if (info.metadata or {}).get("sha256") == sha and info.size_bytes == len(data):
            return False
    except NotFoundException:
        pass
    obj.upload(data=data, mode="wb", pre_sign=False, content_type=content_type, metadata={"sha256": sha})
    return True


def content_type_for(path: str) -> str:
    return {"gif": "image/gif", "csv": "text/csv", "json": "application/json"}.get(path.rsplit(".", 1)[-1],
                                                                                  "application/octet-stream")


def tag_commit(cfg: Config, repo: str, tag: str) -> str | None:
    try:
        return lakefs.Repository(repo, client=client(cfg)).tag(tag).get_commit().id
    except NotFoundException:
        return None


def create_tag(cfg: Config, repo: str, tag: str, commit_id: str) -> str:
    existing = tag_commit(cfg, repo, tag)
    if existing is not None:
        if existing != commit_id:
            raise IntegrityError(f"tag {tag} in {repo} points at {existing[:12]}, expected {commit_id[:12]}")
        return existing
    lakefs.Repository(repo, client=client(cfg)).tag(tag).create(commit_id)
    return commit_id


def commit_info(cfg: Config, repo: str, ref: str) -> dict:
    c = lakefs.Repository(repo, client=client(cfg)).ref(ref).get_commit()
    return {"id": c.id, "parents": list(c.parents), "committer": c.committer, "message": c.message,
            "creation_date": datetime.fromtimestamp(c.creation_date, timezone.utc).isoformat(),
            "metadata": dict(c.metadata or {})}


def diff(cfg: Config, repo: str, left: str, right: str) -> list[dict]:
    ref = lakefs.Repository(repo, client=client(cfg)).ref(left)
    return [{"type": c.type, "path": c.path, "size_bytes": c.size_bytes} for c in ref.diff(right)]


# --------------------------------------------------------------------------- #
# Proving the bytes are in B2
# --------------------------------------------------------------------------- #

def verify_in_b2(cfg: Config, repo: str, ref: str, path: str, expected_sha: str) -> dict:
    """Read-only: fetch the exact B2 object behind a lakeFS path and check its content hash."""
    info = stat(cfg, repo, ref, path)
    address = info.physical_address
    if not address.startswith(f"s3://{cfg.b2_bucket}/{cfg.b2_prefix}"):
        raise IntegrityError(f"{path} is not stored under this demo's B2 prefix")
    key = address.split("/", 3)[3]
    body = b2_client(cfg).get_object(Bucket=cfg.b2_bucket, Key=key)["Body"].read()
    actual = sha256_hex(body)
    if actual != expected_sha:
        raise IntegrityError(f"B2 object for {path} has sha256 {actual}, expected {expected_sha}")
    return {"path": path, "ref": ref, "b2_endpoint": cfg.b2_endpoint,
            "physical_address": redact_bucket(address, cfg.b2_bucket),
            "bytes": len(body), "sha256": actual, "matches_manifest": True}


def b2_inventory(cfg: Config, repo: str) -> dict:
    """Read-only listing of what this repository has written to B2."""
    namespace = lakefs.Repository(repo, client=client(cfg)).properties.storage_namespace
    prefix = namespace.split("/", 3)[3] + "/"
    s3 = b2_client(cfg)
    groups: dict[str, list[int]] = {}
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=cfg.b2_bucket, Prefix=prefix):
        for o in page.get("Contents", []):
            top = o["Key"][len(prefix):].split("/", 1)[0]
            kind = "_lakefs/ (commit and range metadata files)" if top == "_lakefs" else \
                   "data/ (object contents)" if top == "data" else top
            g = groups.setdefault(kind, [0, 0])
            g[0] += 1
            g[1] += o["Size"]
    return {"namespace": redact_bucket(namespace, cfg.b2_bucket),
            "groups": {k: {"objects": v[0], "bytes": v[1]} for k, v in sorted(groups.items())}}


# --------------------------------------------------------------------------- #
# Datasets
# --------------------------------------------------------------------------- #

def get_dataset(cfg: Config, name: str, ref: str | None = None):
    api = datasets_api(cfg)
    try:
        return api.get_dataset_by_ref(name, ref) if ref else api.get_dataset(name)
    except ApiException as e:
        if e.status == 404:
            return None
        raise


def dataset_items(dataset) -> list[dict]:
    return sorted(({"target": i.target, "repository": i.repository, "commit": i.ref.id,
                    "path": i.object.path, "status": getattr(i, "status", None)}
                   for i in dataset.definition.data), key=lambda r: r["target"])


def make_items(items: list[dict]) -> list:
    return [ent.DatasetDataItem(target=i["target"], repository=i["repository"],
                                ref=ent.DatasetRef(type="commit", id=i["commit"]), type="object",
                                object=ent.DatasetLocator(path=i["path"])) for i in items]


def create_dataset(cfg: Config, name: str, description: str, items: list[dict], message: str):
    definition = ent.DatasetDefinition(description=description, data=make_items(items))
    return datasets_api(cfg).create_dataset(ent.DatasetCreation(
        name=name, definition=definition, publish=ent.DatasetPublish(message=message)))


def update_dataset(cfg: Config, name: str, description: str, items: list[dict], message: str):
    definition = ent.DatasetDefinition(description=description, data=make_items(items))
    return datasets_api(cfg).update_dataset(name, ent.DatasetUpdate(
        definition=definition, publish=ent.DatasetPublish(message=message)))


def dataset_versions(cfg: Config, name: str) -> list:
    return list(datasets_api(cfg).list_dataset_versions(name).results)


def dataset_diff(cfg: Config, name: str, left: str, right: str):
    return datasets_api(cfg).diff_dataset(name, left, right)


# --------------------------------------------------------------------------- #
# A read-only principal for the released Dataset
# --------------------------------------------------------------------------- #

def reader_policy_statements(cfg: Config) -> list:
    ds = cfg.dataset
    return [
        ent.Statement(effect="allow", action=["fs:ListObjects", "fs:ReadObject", "fs:ReadRepository"],
                      resource=f"arn:lakefs:fs:::repository/{ds}"),
        ent.Statement(effect="allow", action=["fs:ReadObject"],
                      resource=f"arn:lakefs:fs:::repository/{ds}/object/*"),
        ent.Statement(effect="allow", action=["dataset:ReadDataset"],
                      resource=f"arn:lakefs:dataset:::dataset/{ds}"),
    ]


def ensure_reader(cfg: Config) -> tuple[str, str]:
    """Create (or reuse) the Dataset reader and return its credentials.

    The secret is kept in the local work directory, outside the repository, and is never printed.
    """
    api = auth_api(cfg)
    try:
        api.get_policy(cfg.reader_policy)
    except ApiException as e:
        if e.status != 404:
            raise
        api.create_policy(ent.Policy(id=cfg.reader_policy, statement=reader_policy_statements(cfg)))
    try:
        api.get_user(cfg.reader_user)
        attached = [p.id for p in api.list_user_policies(cfg.reader_user).results]
        if cfg.reader_policy not in attached:
            raise OwnershipError(f"user '{cfg.reader_user}' exists but was not created by this demo")
    except ApiException as e:
        if e.status != 404:
            raise
        api.create_user(ent.UserCreation(id=cfg.reader_user))
        api.attach_policy_to_user(cfg.reader_user, cfg.reader_policy)

    creds_file = cfg.state_dir / "reader-credentials.json"
    if creds_file.exists():
        saved = json.loads(creds_file.read_text())
        listed = [c.access_key_id for c in api.list_user_credentials(cfg.reader_user).results]
        if saved.get("access_key_id") in listed:
            return saved["access_key_id"], saved["secret_access_key"]
    for c in api.list_user_credentials(cfg.reader_user).results:
        api.delete_credentials(cfg.reader_user, c.access_key_id)
    created = api.create_credentials(cfg.reader_user)
    cfg.state_dir.mkdir(parents=True, exist_ok=True)
    creds_file.write_text(json.dumps({"access_key_id": created.access_key_id,
                                      "secret_access_key": created.secret_access_key}))
    creds_file.chmod(0o600)
    return created.access_key_id, created.secret_access_key


def try_read(cfg: Config, cl: lakefs.Client, repo: str, ref: str, path: str) -> dict:
    """Attempt a read and classify the outcome, so a missing item is not mistaken for a denial."""
    try:
        data = read(cfg, repo, ref, path, cl=cl)
        return {"uri": f"lakefs://{repo}/{ref}/{path}", "outcome": "read", "bytes": len(data),
                "sha256": sha256_hex(data)}
    except NotFoundException:
        return {"uri": f"lakefs://{repo}/{ref}/{path}", "outcome": "not found (not in this release)"}
    except (ForbiddenException, NotAuthorizedException) as e:
        return {"uri": f"lakefs://{repo}/{ref}/{path}",
                "outcome": f"denied ({getattr(e, 'status_code', '403')}: insufficient permissions)"}
