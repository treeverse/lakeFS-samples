"""Read the lakeFS audit log and build a verifiable audit report."""
import datetime as dt
import hashlib
import html
import json
import time

import pandas as pd

AUDIT_TABLE = "lakefssystem.main.system.audit_log"
COLUMNS = ["time", "user", "operation_id", "method", "repository", "ref", "status_code", "client", "path"]


def audit_catalog(lakefs_endpoint, access_key, secret_key, s3_endpoint, s3_access_key, s3_secret_key):
    """lakeFS serves its audit log through its own Iceberg REST catalog."""
    from pyiceberg.catalog.rest import RestCatalog
    return RestCatalog(
        "lakefs",
        uri=f"{lakefs_endpoint.rstrip('/')}/iceberg/api",
        credential=f"{access_key}:{secret_key}",
        **{
            # The table's data files live in the object store; read them directly.
            "s3.endpoint": s3_endpoint,
            "s3.access-key-id": s3_access_key,
            "s3.secret-access-key": s3_secret_key,
            "s3.region": "us-east-1",
        },
    )


def read_audit_log(catalog, since, users=None):
    """Return audit events since a UTC datetime, optionally limited to some users."""
    table = catalog.load_table(AUDIT_TABLE)
    df = table.scan(row_filter=f"time >= '{since.isoformat()}'").to_pandas()
    if users:
        df = df[df["user"].isin(users)]
    df = df.sort_values("time").reset_index(drop=True)
    df["outcome"] = df["status_code"].map(lambda s: "allowed" if s < 400 else ("DENIED" if s in (401, 403) else "error"))
    return df[COLUMNS + ["outcome"]]


def wait_for_audit_events(catalog, since, users, until_operation, timeout=120):
    """The audit log is flushed in batches; wait until a known final event has landed."""
    deadline = time.time() + timeout
    while True:
        df = read_audit_log(catalog, since, users)
        if (df["operation_id"] == until_operation).any():
            return df
        if time.time() > deadline:
            print(f"⚠️ {until_operation} not in the audit log yet - showing what has been flushed so far")
            return df
        time.sleep(3)


def canonical_json(obj):
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), default=str).encode()


def sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def build_report(**sections):
    """Assemble the evidence into one JSON document and fingerprint it."""
    report = {"report_version": 1,
              "generated_at": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"),
              **sections}
    body = canonical_json(report)
    return report, body, sha256(body)


def _table(rows, columns):
    head = "".join(f"<th>{html.escape(c)}</th>" for c in columns)
    body = ""
    for r in rows:
        denied = str(r.get("outcome", "")) == "DENIED"
        cells = "".join(f"<td>{html.escape(str(r.get(c, '')))}</td>" for c in columns)
        body += f"<tr class='{'denied' if denied else ''}'>{cells}</tr>"
    return f"<table><thead><tr>{head}</tr></thead><tbody>{body}</tbody></table>"


def render_html(report, digest):
    e = html.escape
    pr = report["pull_request"]
    commits = report["agent_commits"]
    audit = report["audit_events"]
    denied = [a for a in audit if a["outcome"] == "DENIED"]
    commit_rows = [{"commit": c["id"][:12], "message": c["message"], "committer": c["committer"],
                    "tools": c["metadata"].get("tools", ""),
                    "rows": f"{c['metadata'].get('rows_before', '')} → {c['metadata'].get('rows_after', '')}",
                    "reasoning": c["metadata"].get("reasoning", "")} for c in commits]
    return f"""<!doctype html><html><head><meta charset="utf-8"><title>Agent audit report - task {e(report['task']['id'])}</title>
<style>
body{{font-family:system-ui,sans-serif;margin:2rem;color:#1b1b2f;max-width:1200px}}
h1{{margin-bottom:0}} .sub{{color:#666;margin-top:.25rem}}
table{{border-collapse:collapse;width:100%;margin:.5rem 0 1.5rem;font-size:13px}}
th,td{{border:1px solid #ddd;padding:4px 8px;text-align:left;vertical-align:top}} th{{background:#f3f4f8}}
tr.denied td{{background:#fde8e8}} .kv td:first-child{{font-weight:600;width:220px}}
code{{background:#f3f4f8;padding:1px 4px;border-radius:3px}} .ok{{color:#0a7d33}} .bad{{color:#b3261e}}
</style></head><body>
<h1>Agent audit report</h1>
<p class="sub">Task <code>{e(report['task']['id'])}</code> · agent <code>{e(report['agent']['id'])}</code> ·
generated {e(report['generated_at'])}</p>
<table class="kv">
<tr><td>Repository</td><td><code>{e(report['repository'])}</code></td></tr>
<tr><td>Task</td><td>{e(report['task']['description'])}</td></tr>
<tr><td>Agent identity</td><td><code>{e(report['agent']['id'])}</code> (group <code>{e(report['agent']['group'])}</code>,
planner <code>{e(report['agent']['planner'])}</code>)</td></tr>
<tr><td>Workspace branch</td><td><code>{e(report['workspace']['branch'])}</code> from base commit
<code>{e(report['workspace']['base_commit'][:12])}</code></td></tr>
<tr><td>Pull request</td><td><code>{e(pr['id'])}</code> "{e(pr['title'])}" - opened by <code>{e(pr['author'])}</code>,
status <b>{e(pr['status'])}</b></td></tr>
<tr><td>Decision</td><td>{e(report['review']['decision'])} by <code>{e(report['review']['reviewer'])}</code> -
merge commit <code>{e(str(report['review'].get('merge_commit') or '-')[:12])}</code></td></tr>
<tr><td>Denied attempts</td><td class="{'bad' if denied else 'ok'}">{len(denied)}</td></tr>
<tr><td>Report SHA-256</td><td><code>{e(digest)}</code></td></tr>
</table>
<h2>Agent commits</h2>{_table(commit_rows, ['commit', 'message', 'committer', 'tools', 'rows', 'reasoning'])}
<h2>Data diff (main ↔ agent branch)</h2>{_table(report['diff'], ['type', 'path', 'size_bytes'])}
<h2>Guardrail checks</h2>{_table(report['guardrail_checks'], ['attempt', 'expected', 'status', 'result'])}
<h2>Audit log (server-side, from lakeFS)</h2>{_table(audit, ['time', 'user', 'operation_id', 'ref', 'status_code', 'outcome', 'client'])}
<h2>Agent policy</h2><pre>{e(json.dumps(report['agent']['policy'], indent=2))}</pre>
</body></html>"""
