# Design

60,000 items at 190 calls at a time take about 14 hours if an item takes 160 seconds on
average, and 26 hours if every item takes 5 minutes. A run must therefore survive deploys
and crashes. *Slice* marks what differs in this repository.

## From request to downstream
A Kubernetes CronJob requests the run, and a Deployment runs the workers (10 with 20 slots
each). All state is in Postgres (*slice: SQLite, one worker process*).
- **Run:** `requested` → `running` → `finalizing` → `completed` or `failed`.
- **Item:** `pending` → `running` → `succeeded` or `failed`. A retry goes back to `pending`.

When no item is open, any worker writes the outputs and the manifest, sets the final state
and notifies downstream. Every step can be repeated, so a crash between two is harmless.

**API limit.** A worker can claim an item only if fewer than 190 are `running` in all runs.
The check and the claim are one step under a lock (in Postgres, an advisory lock). The 10
spare calls are for those that the API still runs after a worker crashes.

## Retries and stops
- **Retried:** timeouts, rate limits, 5xx, empty outputs and unexpected errors. 5 attempts,
  after 1, 2, 4 and 8 minutes, each reduced by up to half at random. **Not retried:** bad input.
- **Crash:** a worker holds an item with a 2-minute lease and renews it every 30 seconds. If
  it dies, the item returns. A crash uses an attempt, so an item that kills its worker ends
  as `failed`.
- **Deploy:** on SIGTERM, a worker finishes its calls (310 s timeout, 330 s grace period).
- **Not twice:** after a crash the API can be called again, with `run_id/item_id` as
  idempotency key. The result counts once: only the current lease holder can save it.

## What downstream receives
The run id, the status and the location of the manifest: totals, outputs, and failed items
with reasons. At most 0.5% failed is `completed`. Above that it is `failed`, and downstream
must not start. We notify until it accepts, so it can hear twice and must ignore a known run id.

## Wrong without failing
An empty output is a failure. 3,000 of them are 5%, so the run alerts early and ends as
`failed`. A run without items is an error (assumption). Next: compare output size,
duration and failure reasons with the previous run, to catch outputs that are wrong but not empty.

## Operation
- **Measure:** items by state, calls in progress, retries and failures by reason, estimated end
  (*slice: log lines*).
- **Alert the owning team:** no progress for 15 minutes, failures over 0.5%, estimated end after
  the deadline, notification not accepted. **Tell the downstream team** only if a run is late or failed.
- In production, alerts come from metrics. The slice logs its alert once per run, and a crash
  between saving `alerted_at` and writing the log loses it.
- Leases use each worker's clock. In production, use the clock of Postgres.

## Left out, and why
- **`retry-failed`** (first next step): reopens only the failed items of a run. Today a `failed`
  run needs a new run. The notification then needs a revision number.
- **Pause during an API outage** (next improvement): five attempts cover only 7.5 to 15 minutes. A
  longer outage can fail the run. Workers should stop claiming while most calls fail. Until then,
  `retry-failed` is the recovery.
- **Postgres, Kubernetes, metrics:** they need real infrastructure, and the logic is the same.
- **Other teams:** the item processor is a function we pass in. Priorities between runs come later.
- **10 times more items:** the API limit decides the duration (about 6 days), not our service.
