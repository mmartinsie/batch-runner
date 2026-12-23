# batch-runner

Processes a large batch of items through a slow external API, and tells the downstream
step when the run is finished. This is a first slice: the API and the downstream step are
fake, and the state is in SQLite. [DESIGN.md](ai/DESIGN.md) explains the decisions.

## Run it

You need Python 3.12 and make. There is nothing to install.

```
make run
```

It requests a run of 1,000 small items and works until downstream accepts the result, in
about 20 seconds. Some calls fail on purpose, so you will see retries in the log.

The results are in `data/output/<run_id>/`:
- `manifest.json`: the status, the totals and the failed items with their reasons.
- `outputs.jsonl`: one line for each item that succeeded.

## Stop it in the middle

Start `make run`, and kill it from another terminal after a few seconds:

```
pkill -9 -f "python3 -m batch_runner"
```

Then type `make run` again. It continues the same run: the items of the dead process
return when their lease expires (5 seconds in the demo). With Ctrl+C or SIGTERM, it
finishes the calls in progress before it stops.

`rm -r data` deletes all the runs.

## Test it

```
make test
```

The first time, this creates `.venv` and downloads pytest. Most tests use a fake clock.
Only `test_restart.py` waits for real, because it kills and restarts the real program.

## Where to look

| File | Content |
|---|---|
| `batch_runner/model.py` | The states, and the 0.5% rule |
| `batch_runner/store.py` | All the SQL: claims, leases, results |
| `batch_runner/worker.py` | Slots, drain and heartbeat |
| `batch_runner/retry.py` | What is retried, and when |
| `batch_runner/finish.py` | Outputs, manifest, notification and alert |
| `batch_runner/report.py` | Progress line and summary |
| `batch_runner/fake_api.py`, `downstream.py` | The two fakes |
| `batch_runner/__main__.py` | The demo |
