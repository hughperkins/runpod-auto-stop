# runpod-auto-stop

A deterministic, standard-library-only Python watchdog for Runpod Pods. Run it
once every five minutes from cron. It stops a Pod after an hour of sampled
inactivity and verifies that the Pod actually entered `EXITED`. It never deletes
Pods or volumes.

Requires Python 3.10+ and Linux (`fcntl` for locking). Uses Runpod REST API v2,
with Pod read/write permission. No GraphQL permission or AI service is needed.

## Idle policy

- GPU utilization of at least 1%, CPU utilization of at least 10%, or a workload
  heartbeat counts as activity. GPU memory occupancy does not.
- The first observation starts a full one-hour grace period. Timestamps persist
  between invocations. Twelve five-minute samples span only 55 minutes; elapsed
  time determines eligibility, never a sample count.
- Missing/invalid telemetry, failed list/metric reads, clock rollback, Pod restart, or a
  sampling gap longer than 15 minutes requires a fresh idle observation period.
  Unknown telemetry is never silently treated as zero utilization. A frozen
  runtime uptime counter also invalidates the observation.
- Immediately before a stop, re-fetch the Pod and re-read its heartbeat. A new
  workload or lifecycle change cancels the stop. Stop errors retry on subsequent
  invocations; success requires a fresh API read showing `EXITED`.
- All standalone Pods visible to the key are eligible, including CPU Pods.
  Allow/exclude lists can narrow the scope. Cluster members are not managed.

Utilization is an instantaneous sample, not an activity history. Five-minute
polling can miss short bursts. Record heartbeats from real work to protect those
jobs and CPU/network-heavy work below the utilization threshold. Health checks,
open SSH sessions and a loaded model are not workload heartbeats. A hung job
that continues sending heartbeats will continue to count as active.

Under regular polling, a Pod becomes eligible about 60–65 minutes after its last
recorded activity. This is not an absolute cost cap: outages, unknown telemetry,
locked Pods, insufficient API permissions or a stopped jump host can prevent a
stop. Stopped Pods can still incur retained-storage charges.

## Try without stopping anything

```bash
python3 runpod_auto_stop.py --key-file ~/setenv_runpod.sh check
python3 runpod_auto_stop.py status
```

`check` defaults to dry-run. Add `--apply` to allow actual stop requests. Dry-run
still updates observation state, so enabling `--apply` can immediately stop Pods
already observed idle for a full hour.

Credentials can be `RUNPOD_API_KEY` / `RUNPOD_APIKEY` environment variables or a
user-owned file with mode 600. The file can contain a plain token or a single
`export RUNPOD_APIKEY=...` / `export RUNPOD_API_KEY=...` assignment. Shell files
are parsed, never executed. Tokens and raw API responses are not logged. API redirects are refused so
Authorization headers cannot be forwarded to a redirected endpoint.

```bash
python3 runpod_auto_stop.py heartbeat POD_ID
```

Run that from a job controller when real work starts, periodically while work is
active (e.g. every minute), and when it ends. It needs no API credentials and
can run while a watchdog check holds its own lock. Heartbeat paths are on this
jump host, not on the rented Pod.

## Cron

From this checkout, first print the proposed crontab without changing anything:

```bash
python3 install_cron.py --key-file ~/setenv_runpod.sh --apply
```

After review, install the five-minute job:

```bash
python3 install_cron.py --key-file ~/setenv_runpod.sh --apply --install
```

Omit `--apply` to commission in dry-run mode. Re-running the installer updates
its marked block without duplicating it or changing unrelated jobs. To remove
only this job, use `python3 install_cron.py --remove`. No cron job is installed
merely by cloning, testing, or running a check.

The generated job uses absolute paths, a `*/5 * * * *` schedule, GNU `timeout`
(default 240 seconds plus 10 seconds before SIGKILL), and the watchdog's process
lock. No background watchdog service or tmux session is required. The system's
cron daemon and this jump host must be running. Changes to the checkout affect
subsequent cron runs; keep it at a reviewed revision.

The installer requires a private credential file because cron does not inherit
the interactive shell's exported variables. It parses the file without executing
it, and puts only its path in the crontab. Configuration, state and log paths
containing spaces or cron's special `%` character are quoted/escaped.

Inspect operation:

```bash
crontab -l
tail -n 30 ~/.local/state/runpod-auto-stop/watchdog.log
python3 runpod_auto_stop.py status
```

The JSON status includes the latest check mode (`apply` or `dry-run`). It exits
nonzero when no successful check exists, the last check failed, or success is
older than 15 minutes. Override that age with `status --max-age-seconds 600`.
Logs are appended to `~/.local/state/runpod-auto-stop/watchdog.log`, created with
mode 600; ordinary log rotation can be configured if needed.

## Configuration

Optional JSON at `~/.config/runpod-auto-stop/config.json`, or `--config PATH`:

```json
{
  "key_file": "~/setenv_runpod.sh",
  "state_dir": "~/.local/state/runpod-auto-stop",
  "idle_seconds": 3600,
  "max_sample_gap_seconds": 900,
  "gpu_busy_percent": 1,
  "cpu_busy_percent": 10,
  "request_timeout_seconds": 20,
  "max_run_seconds": 240,
  "pod_ids": [],
  "exclude_pod_ids": []
}
```

An empty `pod_ids` list selects all standalone Pods. `exclude_pod_ids` wins over
`pod_ids`. State/heartbeats stay outside the repo, written atomically with private
file permissions. `status` shows the last successful check, its age, errors and
per-Pod activity timestamps without making network calls.

JSON log events go to stdout. Nonzero exit means a check failed or telemetry was
unknown. Checks use a nonblocking process lock so overlapping runs do not act
concurrently. Every request has a timeout and each invocation has a time budget;
cron should additionally impose an external process timeout.

## Tests

```bash
python3 -m unittest -v
```

Tests use fake time/API responses. They do not create, rent or stop real Pods.

API contracts: [list Pods](https://docs.runpod.io/api-reference-v2/pods/list-pods),
[Pod state transitions](https://docs.runpod.io/api-reference-v2/pods/trigger-a-pod-state-transition).
