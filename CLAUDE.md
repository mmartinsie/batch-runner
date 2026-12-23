# CLAUDE.md: batch-runner

Take-home exercise, 2 hours at most. The brief is the PDF in this folder. Read it first.
The goal is a thin slice that works from start to end and that I can explain line by line.

## How we work
- I make the final design decisions. If you need to change something in the design below,
  stop and give me two options with their trade-offs.
- Challenge the design. If something would fail in production, tell me directly.
- One small step at a time. Show me the plan for the step before you write code.
- Do not add features that I did not ask for. Suggest them in one line instead.
- If the brief is not clear, propose an assumption. I confirm it and we write it in
  DESIGN.md.

## Code
- Python 3.12, type hints, small functions, clear names.
- Standard library first (SQLite for state). pytest for tests. Ask me before you add
  another dependency.
- Keep the business logic separate from storage, the external API and the clock, so
  that tests can replace them.
- No silent failures: every error is handled, or it is logged and raised.
- Comments explain why, not what.

## Tests
- Write the tests with the code, in the same commit.
- Test behaviour, not implementation details.
- Cover the failure cases, not only the happy path.
- Tests are fast and deterministic: no real waiting, no network, fixed random seeds.
- Run the full test suite before each commit. Never say that something works if you did
  not run it.

## Commits
- One small change per commit. The tests pass in every commit.
- Short message in the imperative.
- I review the diff before each commit. Do not commit until I say yes.

## Commands
- Run the demo: `make run` (small batch, short waits, some failures)
- Test: `make test`

## Design decisions (draft)
I prepared this first draft with Claude in a separate chat. I review it and change it before we
write code.

**Size.** 60,000 items with 200 calls at a time. If the average item takes 160 seconds,
a run takes about 13 hours. The worst case (5 minutes each) is 25 hours.

**State.** All state is in a database, never only in memory. SQLite on the laptop,
Postgres in production.
- Run: `requested` -> `running` -> `finalizing` -> `completed` or `failed`. A separate
  `notified_at` time records when downstream accepted the notification.
- Item: `pending` -> `running` -> `succeeded` or `failed`. A retry returns the item to
  `pending` with a time for the next attempt.

**Stops in the middle of an item.** A worker takes an item with a lease of 2 minutes and
renews it every 30 seconds. If the worker dies, the lease expires and another worker
takes the item.
- An item can be processed more than once, but its result counts only once. The output
  key is always `run_id/item_id`, and a worker can save a result only if it still holds
  the lease.
- The API call can happen twice after a crash. We send `run_id/item_id` as an idempotency
  key, in case the API supports it.
- On SIGTERM, a worker drains: it stops taking items, finishes the ones it has and keeps
  renewing their leases. The grace period (330 seconds) is longer than the slowest item.
- A recovered item can run again at once: we only need the result. The old call may still
  be in progress, and the idempotency key covers that if the API supports it.
- Each start of a worker gets a random id, so it cannot be confused with a dead one.
- Leases use the clock of each worker. DESIGN.md: in production, use the clock of Postgres,
  so that machines with different clocks agree.
- Every API call has a hard timeout. Without it, a stuck call renews its lease forever.

**Retries.** Temporary failures (timeout, rate limit, 5xx): 5 attempts at most, with
exponential backoff and jitter: 1, 2, 4 and 8 minutes, each reduced by up to half. The
times are configurable. An unexpected error is retried too, and logged with its traceback.
Bad input: no retry. A crash counts as an attempt, so an
item that always kills the worker does not block the run.

- Known weak point: five attempts cover only 7.5 to 15 minutes, so a longer API outage can
  push the run over 0.5%. Not in the code. DESIGN.md describes the next improvement (pause
  all claims while most calls fail) and the recovery (`retry-failed`).

**API limit.** The database enforces it: a worker can take an item only if fewer than 200
items are `running` across all runs. The check and the claim are one serialized step, so
the number of workers does not matter. After a hard crash the API may still be running
the old call, so production uses a limit a little under 200.

**End of the run.** When no item is `pending` or `running`, the run moves to `finalizing`.
Any worker can pick up a run that is `finalizing` or not yet notified, so a crash here
does not leave downstream waiting. Every step is safe to repeat.
- If failures pass 0.5% during the run, alert immediately but finish the remaining items.
  `alerted_at` on the run keeps the alert to one. DESIGN.md: a crash between that update
  and the log loses the alert, so in production the alert comes from metrics.
- A drain also stops the finisher. Another worker, or the next start, continues from the
  saved state.
- At most 0.5% failed (300 of 60,000): `completed`. The downstream step can start.
- More than 0.5%: `failed`. The downstream step does not start and a person decides.

**Downstream.** It receives a manifest: run id, status, totals, location of the outputs,
and the list of failed items with the reason. We write the manifest first and send the
notification after. A `failed` run is notified too: downstream checks the status and does
not start. The notification is retried until it is accepted, so it can arrive
twice: `run_id` lets the consumer ignore the second one.

**Wrong without failing.** An empty or invalid output is a failure, not a success. An empty
output is retried, with the reason `empty_output`. If it stays empty, the item fails. Then
3,000 empty outputs are 5% of the run, which is over the limit: we alert as soon as it is
passed, and the run ends as `failed`.
Later: compare each run with the previous one (output size, duration, failure reasons).

**Operation.** Kubernetes: a CronJob requests the run and a Deployment runs the workers.
- Measure: items by state, failures by reason, retries, API calls in progress, estimated
  end time.
- Alert the team that owns the service: no progress for 15 minutes, failures over 0.5%,
  or an estimated end after the deadline. Tell the downstream team only if the run is
  late or failed.

## Plan for the slice
1. State model and storage, with the item and run transitions.
2. Worker with a fake API, slots and retries.
3. Recovery: an expired lease returns the item, and a late worker cannot save its result.
4. End of the run: failure limit, manifest and notification to a fake downstream step.
   Then, if there is time: `retry-failed`, which reopens only the failed items of a run.
   DESIGN.md describes it in any case.
5. `make run`, structured logs with a run summary, README.md and DESIGN.md.

If time is short, cut from step 5. Do not cut recovery or its tests.

## Out of scope
- Web UI, user accounts and priorities between runs.
- Real cloud infrastructure and autoscaling.
- Support for other teams. The item processor is a function that we pass in, so it stays
  possible.
- Comparison with previous runs.