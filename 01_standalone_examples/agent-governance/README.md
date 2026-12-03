# Governing AI Agents with lakeFS

Start by ⭐️ starring [lakeFS Community](https://go.lakefs.io/oreilly-course) project.

An AI agent is asked to clean up a production dataset. Instead of production credentials, lakeFS gives
it an identity of its own, an isolated branch to work on, and a pull request it can open but not merge.
A human reviews every commit the agent made, merges, and then audits the whole run - including the
things the agent tried and was not allowed to do.

* In this demo you will:
1. **Create an agent user** - `agent-curator-01`, in an `Agents` group, with an RBAC policy that lets each
   agent write only to branches named after itself
2. **Give it an isolated environment** - a zero-copy branch of production, with `main` protected
3. **Prove the isolation** - the agent's own credentials are denied when it tries to write to `main`,
   create other branches, delete things or grant itself more access
4. **Let the agent work** - it profiles the data, removes PII, duplicates and invalid rows, and commits
   after each step with its reasoning in the commit metadata
5. **Open a pull request** - and fail to merge it on its own
6. **Review as a human** - a `data-steward` user reviews the commits, the data diff and the validation
   results, then merges
7. **Audit** - read the lakeFS audit log: every API call by the agent and the reviewer, allowed and denied
8. **Keep the evidence** - store a SHA-256-fingerprinted audit report in lakeFS and verify it after the fact

```
            platform-admin                      agent-curator-01                         data-steward
                  │                                    │                                       │
 Act 1   creates user, group, policy,                  │                                       │
         protects main                                 │                                       │
 Act 2            │                      creates agent-curator-01-task-142                     │
                  │                      tries main / auth / delete ──► 401/403                │
 Act 3            │                      profile → drop PII → commit → dedupe → commit         │
                  │                      → drop invalid rows → commit → validate → commit      │
 Act 4            │                      opens pull request ──────────────────────────────────►│
                  │                      tries to merge ──► 401                                 │
 Act 5            │                                    │                 reviews commits, diff, data, merges
 Act 6-7          │                                    │                 reads audit log, stores fingerprinted report
```

## Agent modes

* **Scripted (default)** - no API key needed. A fixed plan calls the agent's tools in order, so every
  run gives the same result. Best for presenting.
* **Claude** - set `ANTHROPIC_API_KEY` in `.env` and Claude plans the task itself, calling the same tools
  through a tool-use loop. The governance is identical: the tools run with the agent's lakeFS
  credentials, and there is no merge tool.

## Prerequisites

* Docker installed on your local machine
* A lakeFS Enterprise license (RBAC is used). [Contact Sales](https://lakefs.io/contact-sales/) for a license.
* Optional: an [Anthropic API key](https://console.anthropic.com/) for the Claude agent mode

## Setup

1. Clone this repository:

   ```bash
   git clone https://github.com/treeverse/lakeFS-samples
   cd lakeFS-samples/01_standalone_examples/agent-governance
   ```

2. Copy `.env.example` to `.env` and fill it in:

   ```bash
   cp .env.example .env
   ```

   ```
   LAKEFS_LICENSE_FILE=/absolute/path/to/your/license.token
   LAKEFS_INSTALLATION_ID=<installation id from your license>
   ANTHROPIC_API_KEY=            # optional
   ```

   Keep the license file **outside** this repository. `.env` is gitignored.

3. Start the environment:

   ```bash
   docker compose up -d --build
   ```

   | Service | URL | Credentials |
   |---|---|---|
   | lakeFS | http://127.0.0.1:8086 | `AKIAIOSFOLKFSSAMPLES` / `wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY` |
   | Jupyter | http://127.0.0.1:8896 | - |
   | MinIO console | http://127.0.0.1:9006 | `minioadmin` / `minioadmin` |

4. Open [`agent-governance.ipynb`](./agent-governance.ipynb) in Jupyter and run it from the top. The
   notebook cleans up after previous runs, so you can run it again at any time.

## Presenting the demo

The notebook prints a link to the lakeFS UI at each step. A good flow:

| Act | Show in the lakeFS UI |
|---|---|
| 1 | **Administration → Users → `agent-curator-01`**, its group and the `AgentsWorkspaceOnly` policy. **Repository settings → Branches** for the protection rule on `main`. |
| 2 | The guardrail table in the notebook: every forbidden action denied for the agent's identity. |
| 3 | The agent branch's **Commits** tab: one commit per step, committer `agent-curator-01`. Open a commit to show its metadata: tools, row counts and the agent's reasoning. |
| 4 | **Pull Requests**: the PR opened by the agent, and the notebook showing its merge attempts denied. |
| 5 | Log in to the UI as the data steward (the notebook prints the keys) and review the PR: **Compare** shows the data diff, and `orders/_quality/validation.json` the checks. Merge from the notebook or the UI. |
| 6 | The audit log in the notebook, with denied calls highlighted. To explore it on its own - for example after the demo has already run - open [`audit-log-explorer.ipynb`](./audit-log-explorer.ipynb). |
| 7 | The `audit-records` branch: the HTML report, and the commit whose metadata holds its SHA-256. |

## How the guardrails work

| Guardrail | Mechanism |
|---|---|
| The agent only writes to its own branches | `fs:CreateBranch` and `fs:CreateCommit` allowed on `repository/<repo>/branch/${user}-*`. `${user}` is replaced with the caller's user id, so one group policy serves every agent. |
| Nobody writes directly to `main` | Branch protection on `main`. Object writes in lakeFS are authorized by object path, not by branch, so RBAC alone cannot stop them; branch protection does, with `403 cannot write to protected branch`. |
| The agent cannot merge | Merging, directly or through a pull request, needs `fs:CreateCommit` on the destination branch, which is denied for `main`. |
| The agent cannot escalate | `auth:*` is denied for agents. |
| Everything is recorded | The lakeFS audit log records every API call with the user, operation, ref, HTTP status and client (`User-Agent`). |

## The audit log

lakeFS Enterprise writes its audit log to an Iceberg table, `system.audit_log`, managed in a system
repository called `lakefssystem`. This sample enables it in `docker-compose.yml`:

```yaml
- LAKEFS_AUDIT_LOG_ENABLED=true
- LAKEFS_AUDIT_LOG_STORAGE_NAMESPACE=s3://example/audit-logs
- LAKEFS_AUDIT_LOG_FLUSH_INTERVAL=5s   # the default is 1m; shortened for the demo
```

The notebook reads the table through the lakeFS Iceberg REST catalog (`http://lakefs:8000/iceberg/api`)
with [PyIceberg](https://py.iceberg.apache.org/). Any Iceberg REST client - Spark, Trino, DuckDB - can
read it the same way.

Notes:

* The audit log needs an object store. It does not work with the `local` blockstore, which is why this
  sample runs MinIO.
* Branch protection rules are cached by lakeFS for a few seconds after they change. The notebook waits
  before the agent starts.

## Files

| File | Purpose |
|---|---|
| `agent-governance.ipynb` | The demo |
| `audit-log-explorer.ipynb` | Read-only queries over the audit log: activity per user, one identity's timeline, denied attempts, writes to `main`, permission changes, the pull request's history |
| `governance/tools.py` | The agent's tools, bound to its identity and branch. No merge tool. |
| `governance/agent.py` | Scripted agent and Claude agent |
| `governance/audit.py` | Reads the audit log; builds and renders the audit report |
| `governance/data.py` | Generates the synthetic orders data |

## Clean up

```bash
docker compose down
```

Generated reports are written to `reports/`, which is gitignored.
