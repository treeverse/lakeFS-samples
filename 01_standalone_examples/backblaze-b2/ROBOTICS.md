# Robotics on Backblaze B2: did the model improve, or did the test change?

A five-to-seven-minute live demo for a robotics engineering lead and a data platform lead, built on the
same lakeFS Enterprise + Backblaze B2 stack as [lakeFS on Backblaze B2](./README.md).

A warehouse robot stalls at a blocked pallet. An operator takes over and completes the delivery. The
clip ends with a successful delivery, so the first reviewer labels the episode *autonomous*. Weeks
later a second reviewer checks the operator log and corrects the label to *assisted*. Last month's
intervention predictor scored 80% on the original benchmark; this month's scores 90% on the revised
one. How much credit does the new model deserve?

The notebook lets the audience see the incident, inspect the evidence, and work out the answer
themselves: half of the ten points came from fixing the test.

> **Explicitly synthetic.** 44 generated episodes (24 training, 20 evaluation) plus one excluded
> capture, built from a fixed seed. Every data operation, model fit, prediction, score and version
> lookup in the live path is real, against lakeFS on your B2 bucket. Nothing in the notebook is a
> hard-coded result.

## What it shows

| Scene | lakeFS capability | What the audience sees |
|---|---|---|
| 1 · Keep the fleet history on B2 | branch, commit, merge on a B2-backed repository | the capture lands as commit **C1**; one object is fetched straight from the B2 endpoint and its SHA-256 matches the manifest; the local working set is cleared and the evidence is still there |
| 2 · Give an engineer just the data they need | **Datasets**, RBAC, **lakeFS Mount** | release **v1** with 62 items pinned to C1; a reader principal can read the release and is denied the source repository; one clip opened as a local file |
| 3 · Recreate last month's release | commits as training inputs, a results repository | model A fitted on C1, scored on `lakefs://…/v1/`: **16/20 · 80%**, saved as a run |
| 4 · Audit one correction | branch, commit metadata, diff, zero-copy | E017's clip next to its operator log; one object changed on a branch; main and v1 untouched; the video was not copied; merge as **C2**; release **v2** repins one item |
| 5 · Reveal what actually improved | versioned test sets | A/v1 vs B/v2 first, then the full 2×2 matrix |
| 6 · Replay the past and hand off a release | immutable references | a fresh process replays A/v1 by run ID after v2 exists; a tampered record and an unknown run fail loudly; a customer stays on v1, moves to v2, and back |

### Expected results

Every number is computed from artifacts at run time. These are the values the tests expect:

| Predictor | Original labels `v1` | Corrected labels `v2` |
|---|---|---|
| **A** · stall time only (threshold 4 s) | 16/20 · 80% | 17/20 · 85% |
| **B** · stall time and obstruction (4 s clear, 2 s obstructed) | 17/20 · 85% | 18/20 · 90% |

The headline gain is +10 points. Holding A fixed, the corrected labels explain +5. Holding v2 fixed,
B earns +5. The reverse decomposition (model holding v1, labels holding B) gives the same split.

* **E017**: a 5 s obstructed stall. Both models predicted *assisted* all along. Only the label changed.
* **E009**: a 3 s obstructed stall. Only B predicts the takeover correctly.
* **E006** and **E014** are genuine errors for both models in both versions.

This is a controlled illustration with 20 synthetic examples. A production rollout needs a
representative validation set.

## Prerequisites

Everything from the [main sample](./README.md#prerequisites): Docker, a Backblaze B2 bucket with an
Application Key, and a lakeFS Enterprise license with the **`datasets`** capability. Nothing else is
needed for the core demo: no GPU, no external AI service, no tracking server, no extra Python packages.

**B2 transaction caps.** Every object read through lakeFS is a download from B2, a *Class B*
transaction. Backblaze accounts with caps enabled allow 2,500 free Class B transactions a day by default. One
repeat run of `python -m robotics run` measured 148 object reads (it prints the count); a first run,
the notebook's extra views and replays add more. Plan for a handful of rehearsals a day, or raise the
cap under **Caps & Alerts** in the B2 console before a demo day. When the cap is reached, lakeFS reports
`AccessDenied: ... Class B cap exceeded`, and preflight explains it.

Optional:

* **lakeFS Mount** (Everest) binary, for the mount path in scene 2 and 4. [Contact lakeFS](https://lakefs.io/contact-sales/).
* A mounted high-performance directory (for example an Everpure FlashBlade NFS export), for the optional staging extension.

## Run it

From `01_standalone_examples/backblaze-b2`, with `.env` filled in as described in the [main README](./README.md#setup):

```bash
docker compose up -d --build
```

Open JupyterLab at [http://127.0.0.1:8895/](http://127.0.0.1:8895/) and run **"Robotics on Backblaze B2"**.
Run the *Setup* section before the audience arrives, then step through the scenes. **Run All** works
too.

Either notebook in this folder can run first. They use different repositories, B2 prefixes and
Dataset names.

### Command line

The `robotics/` package is shared by the notebook and a CLI. Run it in the Jupyter container:

```bash
docker compose exec jupyter-notebook python -m robotics preflight     # settings, license, B2, ownership
docker compose exec jupyter-notebook python -m robotics setup         # scenes 1-2: capture -> C1, Dataset v1
docker compose exec jupyter-notebook python -m robotics run           # scenes 1-5 end to end, prints JSON
docker compose exec jupyter-notebook python -m robotics runs          # registered run IDs and scores
docker compose exec jupyter-notebook python -m robotics replay --run-id <run id>
docker compose exec jupyter-notebook python -m robotics manifest --version v1
docker compose exec jupyter-notebook python -m robotics verify        # re-check C1, B2, v1, v2 and the runs
docker compose exec jupyter-notebook python -m robotics cleanup       # dry run: lists what it would delete
docker compose exec jupyter-notebook python -m robotics cleanup --yes [--purge-b2]
```

Everything is idempotent. A second `run` uploads nothing, creates no commits and publishes no Dataset
version. A run interrupted part-way resumes where it stopped. v1 is never republished over v2.

## Architecture

```
  local working set (disposable)            lakeFS Enterprise                          Backblaze B2 bucket
  ~/.cache/robotics-b2-demo/capture  ──►  repository  robotics-b2-demo-fleet  ──►  robotics-b2-demo/fleet-<ts>/
   44 episodes + 1 excluded,               ingest-capture ─► main   (C1, C2)          data/     object contents
   generated once from a fixed seed        fix-e017-label                             _lakefs/  commit metadata
                                           tags fleet-c1, fleet-c2
                                                │ items pinned to commits
                                                ▼
                                           Dataset robotics-b2-demo-eval  ───────►  datasets/ (definitions)
                                             v1: 62 items @ C1
                                             v2: 61 @ C1, labels/E017.json @ C2
                                                │ read as lakefs://robotics-b2-demo-eval/v1/...
                                                ▼
  model fitting + scoring (notebook / CLI) ──► repository  robotics-b2-demo-results ──► robotics-b2-demo/results-<ts>/
                                             runs/<run id>/run.json, tag run-<run id>

  Postgres (Docker volume): lakeFS metadata only - repository, branch, tag and commit records.
```

### What lives where in the source repository

```
episodes/E017/frames.gif          the clip (approved media, released)
episodes/E017/pre_cutoff.csv      telemetry before the 8 s decision time - the only model input (released)
episodes/E017/telemetry.csv       the full recording, including the control mode (not released)
labels/E017.json                  the label, a mutable object of its own (released)
private/operator-events/E017.json operator takeover and release events with event IDs (never released)
splits/train.json, eval.json      episode membership, cutoff and relative paths
splits/excluded.json              E021, excluded from evaluation after a telemetry gap
features/definition.json          the feature definitions
manifests/sha256.json             SHA-256 of every file, fixture version and seed
.demo/owner.json                  marks the repository as this demo's
```

Feature extraction reads `pre_cutoff.csv` only. It refuses rows at or after the cutoff and any outcome
column, and the tests prove that labels, operator events, full recordings and clips cannot change a
feature.

### Ownership and scope

One identifier, `ROBOTICS_DEMO_ID` (default `robotics-b2-demo`), scopes everything this demo creates:
the repositories `<id>-fleet` and `<id>-results`, the B2 prefix `<id>/`, the Dataset `<id>-eval`, the
reader user `<id>-reader` and its policy. Before reusing a repository the demo checks its storage
namespace and its `.demo/owner.json` marker. Before reusing the Dataset it checks an ownership tag in the
description. It refuses identifiers that collide with the dog sample (`backblaze-b2-demo`) or the
Datasets prefix (`datasets`). Set a different `ROBOTICS_DEMO_ID` in `.env` to run an independent copy
against the same bucket.

Cleanup deletes only what passes those checks. Deleting a lakeFS repository leaves its objects in B2,
so `--purge-b2` removes objects under `<id>/` and nowhere else. It never touches the bucket itself,
the Postgres volume, the dog sample or the `datasets/` prefix. Deleting a Dataset in lakeFS leaves its
small definition files under `datasets/`. They are left in place because that prefix is shared.

## Talk track (about six minutes)

**Before the audience arrives**: run *Setup* and scene 1 once, so the cells that follow show `reused`
and run quickly. Open the lakeFS UI in a second tab.

| Time | Scene | Say | Show |
|---|---|---|---|
| 0:00 | Intro | "Last month's model: 80%. This month's: 90%. Before we ship, how much of that ten points is the model?" | The title cell |
| 0:30 | 1 | "The fleet history lives on B2. lakeFS commits it, and this hash is C1. The bytes are really in B2: we fetched this exact object from the B2 endpoint and it matches the manifest. Postgres only holds pointers." | *Where the bytes are*; click the C1 link |
| 1:15 | 1 | "Here is E017. The robot gets to the delivery zone, so the first reviewer called it autonomous." | The two clips |
| 1:45 | 2 | "Engineers get a release, not the bucket. v1 is 62 items, every one pinned to C1. The reader can open the label and cannot touch the source or the operator logs." | The access table; the Dataset in the UI |
| 2:15 | 2 | "Opened like a local file: objects download when you open them, not when you list the folder." | *Open one clip* (mount or SDK) |
| 2:45 | 3 | "Last month's model A on v1: 80%. That's the run ID, and that's exactly the test set." | Scene 3 |
| 3:15 | 4 | "Now the operator log for the same seconds. The takeover starts after the prediction cutoff. The label was wrong." | The timeline with the takeover band |
| 3:45 | 4 | "One object changed, on a branch, with the reason and the event ID in the commit. main and v1 still say autonomous, and the video wasn't copied: same physical address." | *Pause before merging* |
| 4:15 | 4 | "Merge, and release v2. It repins exactly one item." | v1 and v2 side by side |
| 4:45 | 5 | "A on v1, 80%. B on v2, 90%. Would you ship B? How much of that is B's?" *Pause for answers.* | The half-filled matrix |
| 5:15 | 5 | "Holding the model fixed, fixing the test is worth 5 points. B earns the other 5: E009, where obstruction matters." | The full matrix and the two episodes |
| 5:45 | 6 | "A brand-new process, a run ID, nothing else: same inputs, same predictions, 80%, even though v2 exists. A tampered record fails loudly. Your customer stays on v1 until they choose v2, and can go back." | Replay table, failures, hand-off |
| 6:30 | Close | "Can you reopen the exact test set your last release passed, including the labels as they were that day?" | *Where we ended* |

**Discovery question for a prospective customer:** *Can you reopen the exact test set your last
release passed, including the labels as they were that day?*

## lakeFS Mount

The notebook's scene 2 and 4 mount cells run live when Mount is available in the container, and
otherwise fall back to a clearly labelled SDK reader that fetches only the selected objects. A folder of
pre-downloaded files is never presented as a mount: mounts go into new, empty directories and are
unmounted afterwards.

**Does Mount accept a Dataset version?** Not with Everest 0.5.2, the version tested: mounting
`lakefs://robotics-b2-demo-eval/v1/` fails with `repository not found`. The demo therefore has an
authorized engineer mount the source commit behind each release (C1 for v1, C2 for v2), and shows the
consumer's Dataset read separately. The helper tries the Dataset first, so a Mount build that
supports Datasets is used automatically.

### In the container (Linux, FUSE)

Use a Linux Everest binary that matches your Docker CPU (arm64 on Apple silicon), kept outside the
repository:

```bash
EVEREST_LINUX_BINARY=/absolute/path/to/everest \
  docker compose -f docker-compose.yml -f docker-compose.mount.yml up -d --build
docker compose exec jupyter-notebook python -m robotics mount
```

The profile adds `fuse3` to the image (a separate Dockerfile stage, so the default image is unchanged),
`/dev/fuse` and `CAP_SYS_ADMIN`. Mount folders go under `~/.cache/robotics-b2-demo/mounts` in the
container. A FUSE mount cannot sit on the bind-mounted notebooks folder, and the helper refuses to try.

### On your laptop (macOS NFS or Linux FUSE)

The `mount` command needs only the standard library and an Everest binary:

```bash
cd 01_standalone_examples/backblaze-b2
python3 -m robotics mount --everest /path/to/everest              # presigned reads straight from B2
python3 -m robotics mount --everest /path/to/everest --no-presign # proxy reads through lakeFS
```

It mounts C1 and C2 (read-only) into empty folders under `~/.cache/robotics-b2-demo/mounts`, lists
them, reads `labels/E017.json` from both, opens one clip with ordinary file reads while measuring the
cache, and unmounts both. Credentials come from `LAKEFS_ACCESS_KEY_ID` / `LAKEFS_SECRET_ACCESS_KEY`
(default: the sample's demo keys) and reach Everest through its environment, never the command line.
`--keep` leaves the mounts in place for browsing. Unmount with `everest umount <folder>`.

Measured on the test stack (macOS NFS and Linux FUSE alike): listing the 45 episode folders downloaded
nothing; opening E017's 20 KB clip grew the cache from about 40 KB to about 60 KB; the second read
came from the cache.

## Optional: where high-performance storage fits

The core demo needs only B2 and lakeFS. The local capture folder stands in for a fleet's active
working set.

The optional extension lets an operator supply an existing, already-mounted directory (for example an
Everpure FlashBlade NFS export) for capture or staging:

```bash
ROBOTICS_STAGING_HOST_DIR=/mnt/flashblade/robotics ROBOTICS_STAGING_LABEL="FlashBlade NFS export" \
  docker compose -f docker-compose.yml -f docker-compose.staging.yml up -d
docker compose exec jupyter-notebook python -m robotics staging-ingest --dir /staging --label "FlashBlade NFS export"
```

It writes a new capture (episode E022) into its own new sub-directory, reads it back to check every
SHA-256, ingests it into a new branch of the B2-backed repository, reads each object back through
lakeFS, removes only the files it created, and then reopens both the new commit and C1 through lakeFS.
The notebook's last code cell does the same when `ROBOTICS_STAGING_DIR` is set.

This is an application-level copy, and the report says so. The label is whatever the operator supplied,
and the code cannot tell what hardware backs the directory, so a run against a local disk is not
evidence of a FlashBlade test. Native replication, automatic tiering and consistent versioning across
backends need their own engineering validation. Things to test with Everpure:

* object identity across the hop (content hash and size at each stage)
* whether incomplete or in-flight files are visible to the ingest
* retry behaviour on transient errors, and idempotence of a retried ingest
* recovery after an interrupted transfer, and what is left behind

## Tests

Offline tests (fixture, features, leakage, models, scoring, run records and replay against an
in-memory stand-in for lakeFS, notebook structure):

```bash
docker compose exec jupyter-notebook python -m unittest discover -s robotics/tests -t . -v
```

The fixture, scoring and notebook tests need only the standard library, so they also run on the host:
`python3 -m unittest robotics.tests.test_fixture_and_scoring robotics.tests.test_notebook`.

Integration test against real lakeFS and B2. It is opt-in, because the repository's notebook workflow
skips standalone examples and because it uses B2 transactions:

```bash
docker compose exec -e ROBOTICS_INTEGRATION=1 jupyter-notebook \
  python -m unittest robotics.tests.test_integration -v
```

It runs the CLI twice (checking idempotence), replays the inference runs in fresh processes, checks
that an unknown run fails, runs `verify`, and executes the notebook to a temporary file.

## Versions tested

| Component | Version |
|---|---|
| lakeFS Enterprise | 1.114.0 (`treeverse/lakefs-enterprise:latest`, digest `sha256:e330cc28…`, December 2026) |
| Python clients | `lakefs` 0.16.0, `lakefs-enterprise-sdk` 1.100.0, `boto3` 1.35.36 (as pinned in `jupyter/Dockerfile`) |
| Jupyter image | `jupyter/minimal-notebook:notebook-7.0.6`, Python 3.11.6 |
| lakeFS Mount | Everest 0.5.2 (macOS arm64 over NFS; Linux arm64 over FUSE) |
| Backblaze B2 | region `us-east-005`, path-style addressing, region discovery off |
| Host | macOS 26.5 on Apple silicon, Docker 29.4.1 |

The compose file uses the moving `latest` Enterprise tag, so a later pull may differ. The Datasets API
is experimental, and the SDK warns about it on every call (the warnings are silenced).

## Troubleshooting

**lakeFS exits with `identity indexes migration required. Please run 'lakefs migrate up'`.** The
Postgres volume was created by an older lakeFS. Run the migration once, then start again:

```bash
docker compose run --rm --no-deps --entrypoint lakefs lakefs migrate up
docker compose up -d
```

**`AccessDenied: ... Class B cap exceeded`** (shown by lakeFS as a 500). The B2 account's daily
download or transaction cap is used up. Raise it under **Caps & Alerts** in the B2 console, or wait
for the reset at 00:00 GMT. See *B2 transaction caps* above.

**`OwnershipError`.** A repository, Dataset or user with this demo's name exists but was not created by
it, or its B2 prefix is not empty. Set a different `ROBOTICS_DEMO_ID`, or remove the other resource
yourself if you are sure it is unused.

**Mount: `fusermount exited with code 256`.** The mount folder is on a Docker bind mount. Use the
default folder (`~/.cache/robotics-b2-demo/mounts`), and start the container with
`docker-compose.mount.yml`.

**Mount: `could not get commit: ... repository not found` for a Dataset URI.** This Mount build does
not mount Datasets. The helper falls back to the source commits automatically.

**A *denied* result shows `401`.** lakeFS answers an authenticated principal that lacks permission with
`401 insufficient permissions`. A `404` means the path is not in the release.

**The notebook says `reused` everywhere.** That is expected after the first run: every scene finds
and verifies what an earlier run created. To start from scratch, run `cleanup --yes --purge-b2`.
