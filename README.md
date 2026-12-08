# runpod-auto-stop

A deterministic Runpod watchdog for cron. It stops a Pod once the latest poll
shows **12 consecutive idle or missing five-minute observations**. It never
deletes Pods or volumes.

Requires **Python 3.12+**, Linux (`fcntl` for locking), and a Runpod API key with
Pod read/write permission. Runtime code uses only the standard library. No
GraphQL permission or AI service is needed.

## Activity and shutdown

- **CPU utilization strictly greater than 2%** counts as activity; exactly 2%
  does not. GPU utilization of at least 1% also counts as activity. A real
  workload heartbeat counts as activity. GPU memory occupancy does not.
- Positive activity resets the consecutive-idle count. Missing, invalid or
  frozen telemetry counts as idle. Failed metric reads and missed scheduled
  checks also count as missing observations, rather than granting extra time.
- Counts use five-minute clock slots. Repeated checks within the same slot do
  not inflate the count. If a poll is missed, the next invocation includes the
  missing slots. An initial poll can include earlier missing slots since the
  Pod's reported start time.
- Slots whose scheduled boundary was before the Pod started are excluded.
  A restarted Pod starts a new lifecycle count. If the API omits the start time,
  counting begins at first observation, since an earlier start cannot be known.
- As soon as the latest poll meets the threshold, issue the stop request.
  **No pre-stop telemetry re-fetch or heartbeat re-read.** The stop response
  must report `EXITED`; otherwise retry on the next invocation. There is no
  separate post-stop fetch.
- If listing fails, continue checking cached and explicitly configured Pod IDs.
  API errors are logged and return a nonzero exit code, but do not reset idle
  counts or prevent an eligible stop attempt. Failed stops retry next time.
- All standalone Pods visible to the key are eligible, including CPU Pods.
  Allow/exclude lists can narrow the scope. Cluster members are excluded by
  Runpod's standalone Pod listing and managed through its separate cluster API.

Utilization samples can miss short bursts. Send workload heartbeats to account
for real jobs between polls. Health checks, open SSH sessions and a loaded model
are not workload activity. A hung job that continues heartbeating counts as
active. Invalid heartbeats are ignored rather than extending the idle period.

The policy favors shutting down. A working stop endpoint and sufficient API
permissions are still required; authentication failures, network outages or
locked Pods can prevent shutdown. Stopped Pods can retain disk charges.

## Credentials and dry-run

Put the API key in a user-owned file at `~/.config/runpod-auto-stop/api-key`,
with mode 600. The file may contain a plain token or one
`export RUNPOD_APIKEY=...` / `export RUNPOD_API_KEY=...` assignment. Shell files
are parsed, never executed. Alternatively, supply `RUNPOD_API_KEY` or
`RUNPOD_APIKEY` in the environment for interactive checks.

```bash
python3 bin/runpod_auto_stop.py check
python3 bin/runpod_auto_stop.py status
```

`check` defaults to dry-run. Add `--apply` to allow actual stop requests. Dry-run
updates observation state, so a later `--apply` may stop an already-eligible Pod
immediately. A different private key file can be selected with `--key-file PATH`.
Tokens and raw API responses are not logged. API redirects are refused to avoid
forwarding Authorization headers.

## Cron

Print the proposed crontab without changing it:

```bash
python3 bin/install_cron.py --apply
```

After review, install the five-minute job:

```bash
python3 bin/install_cron.py --apply --install
```

Omit `--apply` to install in dry-run mode. Re-running the installer updates its
marked block without duplicating it or changing unrelated jobs. Remove only
this job with `python3 bin/install_cron.py --remove`. Cloning or testing the repo
does not install cron.

The job uses absolute paths, a `*/5 * * * *` schedule, GNU `timeout` (default
240 seconds plus 10 seconds before SIGKILL), and a nonblocking process lock.
Cron must be running. No persistent watchdog process is needed. Subsequent
invocations use the checkout's current code, so keep it at a reviewed revision.

Cron needs a private credential file because it does not inherit the interactive
shell's exported variables. The installer validates the file and stores only
its path in the job. Spaces and cron's special `%` character are escaped.

```bash
crontab -l
tail -n 30 ~/.local/state/runpod-auto-stop/watchdog.log
python3 bin/runpod_auto_stop.py status
```

Status shows the latest check mode, per-Pod counters and last successful check.
It exits nonzero if no successful check exists, the last check failed, or success
is older than 15 minutes. Override that limit with `status --max-age-seconds 600`.
Logs are appended to the file above, created with mode 600. Ordinary log rotation
can be configured if needed.

## Workload heartbeats

```bash
python3 bin/runpod_auto_stop.py heartbeat POD_ID
```

A job controller should send this when work starts, periodically while it is
active (e.g. every minute), and when it ends. It needs no API key and can run
while a check holds its own lock. The controller and cron must share the same
state directory.

## Configuration

Optional JSON at `~/.config/runpod-auto-stop/config.json`, or `--config PATH`:

```json
{
  "idle_observations": 12,
  "gpu_busy_percent": 1,
  "cpu_busy_percent": 2,
  "request_timeout_seconds": 20,
  "max_run_seconds": 240,
  "pod_ids": [],
  "exclude_pod_ids": []
}
```

Optional `key_file` and `state_dir` settings override their standard locations.
The default state directory is `~/.local/state/runpod-auto-stop`. Files are
written atomically with private permissions outside the repo. An empty `pod_ids`
list selects all standalone Pods; `exclude_pod_ids` takes precedence.

## Tests

```bash
python3 -m venv .venv
.venv/bin/python -m pip install --upgrade pip
.venv/bin/python -m pip install --group dev
.venv/bin/python -m pytest
```

Development dependencies, Python version metadata and pytest configuration live
in `pyproject.toml`. The `dev` dependency group installs the test tools.

The pytest suite lives in `tests/` and uses fake time and API responses. It does
not create, rent or stop real Pods. Runnable scripts live in `bin/`.

API contracts: [list Pods](https://docs.runpod.io/api-reference-v2/pods/list-pods),
[Pod state transitions](https://docs.runpod.io/api-reference-v2/pods/trigger-a-pod-state-transition).
