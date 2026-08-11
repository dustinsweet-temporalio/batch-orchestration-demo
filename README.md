# Long-Running Batch Orchestration — Temporal Python Reference Demo

A minimal, runnable Temporal Python demo of a common and tricky shape: a
single long-lived parent workflow ("Main") that orchestrates batches of
child workflows over an extended period, reacts to whichever child
finishes first, spawns further batches on a timer, checkpoints itself via
Continue-As-New, and lets children consult the parent or read its state.

Every file is heavily commented — the goal is for the comments to explain
*why* each pattern is built the way it is, not just what the code does.

## Read the code in this order

1. **`shared.py`** — the dataclasses. Read `MainWorkflowState` first; it's
   the single most important type in the demo, because it's exactly what
   does and doesn't survive a Continue-As-New.
2. **`activities.py`** — one activity worth close attention:
   `long_running_step_activity`, which demonstrates all three reasons to
   heartbeat (liveness, checkpoint/resume, cancellation).
3. **`child_workflows.py`** — three small child workflow types, each
   isolating one pattern: ordinary batch member, consult-and-resume, and
   query-the-parent.
4. **`main_workflow.py`** — the centerpiece. Read top to bottom; the
   docstring at the top of the file maps every section to what it's for.
5. **`worker.py`** / **`starter.py`** — run these to see it all work.
6. **`replay_test.py`** — bonus: a CI-oriented replay test.

## Running it

```
temporal server start-dev          # terminal 1
python worker.py                   # terminal 2
python starter.py                  # terminal 3
```

Then open the Temporal UI (usually `localhost:8233`) and find the workflow
ID `batch-orchestration-demo`. Watch it Continue-As-New after a couple of
batches — Workflow ID stays constant, Run ID changes, and any
still-running children keep going untouched.

## What each pattern is for

| Pattern | Where it is | Why it matters |
|---|---|---|
| Timer-driven spawn inside the parent | `MainWorkflow._maybe_fire_scheduled_spawn` | Use a plain in-workflow timer instead of the Schedules feature when the identity or contents of the next batch depend on state that isn't known until the timer fires — a Schedule has no visibility into that. |
| Branch on *what* a child reports, not just who reported first | `MainWorkflow._drain_child_reports` | Real "first to react" designs are rarely a pure race — the decision usually depends on the outcome's content. |
| Two fan-out/fan-in flavors, clearly separated | `_spawn_batch_join_all` vs. `_spawn_batch_first_to_react` | Join-all blocks on a known, bounded batch; first-to-react is fire-and-forget with signal-based branching. Both are legitimate, for different situations. |
| Batches as named entities | `BatchRecord` | Worth modeling explicitly (not just a counter) any time a batch corresponds to a real unit on the business side with its own membership and strategy. |
| Child consults parent, signal-and-wait | `ConsultingChildWorkflow` + `MainWorkflow.consult_request` | The lighter-weight alternative to Update for request/response between workflows — fire-and-forget in both directions, non-blocking on the event loop. |
| Heartbeats: liveness, checkpoint, cancellation | `activities.long_running_step_activity` | Any activity running longer than a few seconds should heartbeat for all three reasons, not just liveness. |
| Child queries parent's state | `StateReadingChildWorkflow` + `MainWorkflow.get_active_batch_ids` | The correct pattern for a child that needs to read shared state — never have children talk to each other directly or poll a shared external store. |
| `ParentClosePolicy.ABANDON` | Every `workflow.start_child_workflow(...)` call in `MainWorkflow` | Without this, every Continue-As-New would terminate all currently-running children the instant the run closes. |
| Draining handlers before Continue-As-New | `MainWorkflow._continue_as_new_safely`, step 1 | A signal/update handler still mid-execution when CAN fires can have its work lost. |
| Timers as deadlines, not durations | `next_scheduled_spawn_at` stored as an ISO datetime | A duration like "wait 45 days" means nothing after a Continue-As-New resets the run; a concrete deadline survives intact. |
| Signal by Workflow ID, never Run ID | Every `workflow.get_external_workflow_handle(...)` call | Run ID changes on every Continue-As-New; Workflow ID always resolves to whichever run is currently open. |
| Cancelling one specific child | `MainWorkflow.cancel_stalled_child` | Demonstrates targeted cancellation without touching anything else Main is doing — and why the target activity must be heartbeating for the cancellation to actually reach it. |
| Replay testing in CI | `replay_test.py` | Catches non-determinism before it reaches a worker serving real long-running workflows, not after. |

## What's deliberately NOT built out (comment-only in the code)

- **Update-based consult** — the tradeoff against Signal-and-wait is
  explained in `ConsultingChildWorkflow`'s docstring, but the pattern
  actually built is Signal-and-wait, which is the better fit when you
  don't need the caller to see a typed rejection.
- **Signal-with-Start as a dead-letter-queue-style fix** — useful when a
  signal might target a workflow that isn't guaranteed to be running yet;
  related to, but out of scope for, this demo's core focus.
- **Multi-level hierarchy traversal** (grandchild querying grandparent) —
  there's no depth limit in Temporal, but it's out of scope for a minimal
  demo.
- **Reset/idempotency guidance** — this isn't a Temporal primitive; it's
  a design discipline (keep the parent lean, rely on replay, use
  idempotency keys downstream). Nothing to build; worth its own writeup.

## A note on realism vs. legibility

Time scales are compressed (seconds instead of days/weeks) and outcome
logic is a deterministic toy rule based on `child_id`, so you can watch a
full Continue-As-New cycle happen in one local run without waiting a long
time. The PATTERNS are exactly what you'd ship; only the constants and
the toy business rules would change for a real use case.
