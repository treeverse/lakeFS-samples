"""The agent's tools.

Every tool runs with the agent's own lakeFS credentials and only ever touches the
agent's workspace branch. There is deliberately no "merge" tool: the agent can
propose a change (open a pull request) but cannot accept it. Even if this layer were
bypassed, lakeFS itself enforces the same limits through RBAC and branch protection -
the notebook demonstrates that separately.
"""
import datetime as dt
import json
import time

import lakefs_enterprise_sdk
from lakefs_enterprise_sdk import models

from .data import PII_COLUMNS, VALID_COUNTRIES, from_csv_bytes, to_csv_bytes

ALLOWED_PREFIX = "orders/"
VALIDATION_PATH = "orders/_quality/validation.json"

# Tool definitions in the format the Claude Messages API expects. The scripted agent
# calls exactly the same tools, so both modes leave the same kind of trail in lakeFS.
TOOL_SPECS = [
    {
        "name": "list_files",
        "description": "List the files on your workspace branch under a prefix.",
        "input_schema": {
            "type": "object",
            "properties": {"prefix": {"type": "string", "description": "Path prefix, e.g. 'orders/'"}},
            "required": ["prefix"],
            "additionalProperties": False,
        },
    },
    {
        "name": "profile_dataset",
        "description": "Profile a CSV dataset: row count, columns, likely PII columns, duplicate rows, "
                       "invalid country codes and non-positive quantities.",
        "input_schema": {
            "type": "object",
            "properties": {"path": {"type": "string"}},
            "required": ["path"],
            "additionalProperties": False,
        },
    },
    {
        "name": "drop_columns",
        "description": "Remove columns from a CSV dataset on your branch (staged, not committed).",
        "input_schema": {
            "type": "object",
            "properties": {
                "path": {"type": "string"},
                "columns": {"type": "array", "items": {"type": "string"}},
                "reason": {"type": "string", "description": "Why these columns are removed"},
            },
            "required": ["path", "columns", "reason"],
            "additionalProperties": False,
        },
    },
    {
        "name": "remove_duplicates",
        "description": "Remove exact duplicate rows from a CSV dataset on your branch (staged, not committed).",
        "input_schema": {
            "type": "object",
            "properties": {"path": {"type": "string"}, "reason": {"type": "string"}},
            "required": ["path", "reason"],
            "additionalProperties": False,
        },
    },
    {
        "name": "remove_invalid_rows",
        "description": "Remove rows that break a data-quality rule (staged, not committed). Rules: "
                       "'invalid_country' (country not an allowed ISO code), "
                       "'non_positive_quantity' (quantity <= 0).",
        "input_schema": {
            "type": "object",
            "properties": {
                "path": {"type": "string"},
                "rule": {"type": "string", "enum": ["invalid_country", "non_positive_quantity"]},
                "reason": {"type": "string"},
            },
            "required": ["path", "rule", "reason"],
            "additionalProperties": False,
        },
    },
    {
        "name": "run_validation",
        "description": "Run the data-quality checks on a dataset and write the results to "
                       f"{VALIDATION_PATH} on your branch (staged, not committed).",
        "input_schema": {
            "type": "object",
            "properties": {"path": {"type": "string"}},
            "required": ["path"],
            "additionalProperties": False,
        },
    },
    {
        "name": "commit_changes",
        "description": "Commit the staged changes on your branch. Commit after each logical step, "
                       "and explain your reasoning - a human reviewer will read it.",
        "input_schema": {
            "type": "object",
            "properties": {
                "message": {"type": "string", "description": "Short commit message"},
                "reasoning": {"type": "string", "description": "Why this change was made"},
            },
            "required": ["message", "reasoning"],
            "additionalProperties": False,
        },
    },
    {
        "name": "open_pull_request",
        "description": "Open a pull request from your branch into main for human review. "
                       "This is the last step: you cannot merge it yourself.",
        "input_schema": {
            "type": "object",
            "properties": {
                "title": {"type": "string"},
                "description": {"type": "string", "description": "Markdown summary for the reviewer"},
            },
            "required": ["title", "description"],
            "additionalProperties": False,
        },
    },
]


class ToolError(Exception):
    pass


class GovernedTools:
    """Data tools bound to one agent identity, one repository and one workspace branch."""

    def __init__(self, client, repo, branch, agent_id, task_id, run_id, planner, destination="main"):
        self.client = client
        self.repo = repo
        self.branch = branch
        self.destination = destination
        self.agent_id = agent_id
        self.task_id = task_id
        self.run_id = run_id
        self.planner = planner
        self.trace = []           # agent-side record of every tool call
        self._pending = []        # staged steps waiting for the next commit
        self.commits = []
        self.pull_request_id = None

    # ---- helpers ----------------------------------------------------------
    def _check_path(self, path):
        if not path.startswith(ALLOWED_PREFIX):
            raise ToolError(f"path {path!r} is outside this task's scope ({ALLOWED_PREFIX})")

    def _read(self, path):
        self._check_path(path)
        data = self.client.objects_api.get_object(repository=self.repo, ref=self.branch, path=path)
        return from_csv_bytes(bytes(data))

    def _write(self, path, df):
        self._check_path(path)
        self.client.objects_api.upload_object(
            repository=self.repo, branch=self.branch, path=path, content=to_csv_bytes(df))

    def _stage(self, tool, path, before, after, reason, **extra):
        step = {"tool": tool, "path": path, "rows_before": before, "rows_after": after, "reason": reason, **extra}
        self._pending.append(step)
        return step

    # ---- tools ------------------------------------------------------------
    def list_files(self, prefix):
        resp = self.client.objects_api.list_objects(repository=self.repo, ref=self.branch, prefix=prefix)
        return {"files": [{"path": o.path, "size_bytes": o.size_bytes} for o in resp.results]}

    def profile_dataset(self, path):
        df = self._read(path)
        return {
            "path": path,
            "rows": len(df),
            "columns": list(df.columns),
            "likely_pii_columns": [c for c in df.columns if c in PII_COLUMNS],
            "duplicate_rows": int(df.duplicated().sum()),
            "invalid_country_rows": int((~df["country"].isin(VALID_COUNTRIES)).sum()) if "country" in df else None,
            "non_positive_quantity_rows": int((df["quantity"] <= 0).sum()) if "quantity" in df else None,
            "allowed_country_codes": VALID_COUNTRIES,
        }

    def drop_columns(self, path, columns, reason):
        df = self._read(path)
        missing = [c for c in columns if c not in df.columns]
        if missing:
            raise ToolError(f"columns not found: {missing}")
        out = df.drop(columns=columns)
        self._write(path, out)
        return self._stage("drop_columns", path, len(df), len(out), reason, columns=columns)

    def remove_duplicates(self, path, reason):
        df = self._read(path)
        out = df.drop_duplicates()
        self._write(path, out)
        return self._stage("remove_duplicates", path, len(df), len(out), reason)

    def remove_invalid_rows(self, path, rule, reason):
        df = self._read(path)
        if rule == "invalid_country":
            out = df[df["country"].isin(VALID_COUNTRIES)]
        elif rule == "non_positive_quantity":
            out = df[df["quantity"] > 0]
        else:
            raise ToolError(f"unknown rule {rule!r}")
        self._write(path, out)
        return self._stage("remove_invalid_rows", path, len(df), len(out), reason, rule=rule)

    def run_validation(self, path):
        df = self._read(path)
        checks = {
            "no_pii_columns": not any(c in df.columns for c in PII_COLUMNS),
            "no_duplicate_rows": not df.duplicated().any(),
            "valid_country_codes": bool(df["country"].isin(VALID_COUNTRIES).all()),
            "positive_quantities": bool((df["quantity"] > 0).all()),
            "order_id_unique": bool(df["order_id"].is_unique),
        }
        result = {"dataset": path, "rows": len(df), "checks": checks, "passed": all(checks.values()),
                  "validated_at": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")}
        self.client.objects_api.upload_object(
            repository=self.repo, branch=self.branch, path=VALIDATION_PATH,
            content=json.dumps(result, indent=2).encode())
        self._stage("run_validation", VALIDATION_PATH, len(df), len(df), "record data-quality results",
                    passed=result["passed"])
        return result

    def commit_changes(self, message, reasoning):
        if not self._pending:
            raise ToolError("nothing staged to commit")
        steps = self._pending
        metadata = {
            "agent_id": self.agent_id,
            "task_id": self.task_id,
            "run_id": self.run_id,
            "planner": self.planner,
            "tools": ",".join(s["tool"] for s in steps),
            "rows_before": str(steps[0]["rows_before"]),
            "rows_after": str(steps[-1]["rows_after"]),
            "reasoning": reasoning[:1000],
            "steps": json.dumps(steps)[:2000],
        }
        commit = self.client.commits_api.commit(
            repository=self.repo, branch=self.branch,
            commit_creation=models.CommitCreation(message=message, metadata=metadata))
        self._pending = []
        self.commits.append(commit.id)
        return {"commit_id": commit.id, "message": message, "metadata": metadata}

    def open_pull_request(self, title, description):
        if self._pending:
            raise ToolError("commit staged changes before opening a pull request")
        footer = (f"\n\n---\nOpened by agent `{self.agent_id}` · task `{self.task_id}` · run `{self.run_id}` · "
                  f"planner `{self.planner}` · {len(self.commits)} commits")
        pr = self.client.pulls_api.create_pull_request(
            repository=self.repo,
            pull_request_creation=models.PullRequestCreation(
                title=title, description=description + footer,
                source_branch=self.branch, destination_branch=self.destination))
        self.pull_request_id = pr.id
        return {"pull_request_id": pr.id, "status": "open - waiting for human review"}

    # ---- dispatch ---------------------------------------------------------
    def call(self, name, args):
        """Run a tool by name, record it in the trace and return (ok, result)."""
        started = time.time()
        fn = getattr(self, name, None) if name in {t["name"] for t in TOOL_SPECS} else None
        try:
            if fn is None:
                raise ToolError(f"unknown tool {name!r}")
            result, ok = fn(**args), True
        except ToolError as e:
            result, ok = {"error": str(e)}, False
        except lakefs_enterprise_sdk.ApiException as e:
            result, ok = {"error": f"lakeFS returned {e.status}: {(e.body or '').strip()}"}, False
        self.trace.append({
            "time": dt.datetime.now(dt.timezone.utc).isoformat(timespec="milliseconds"),
            "tool": name, "args": args, "ok": ok,
            "result": result, "duration_ms": int((time.time() - started) * 1000),
        })
        return ok, result
