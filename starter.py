"""
Starter for the long-running batch orchestration demo.

Run order:
    1. temporal server start-dev
    2. python worker.py        (separate terminal, leave running)
    3. python starter.py       (this file)

What you'll see:
  - MainWorkflow starts, immediately spawns Batch A (join-all flavor).
  - After ~20s (SCHEDULED_SPAWN_DELAY), the in-workflow timer fires and
    Batch C spawns (also join-all flavor) — this is the timer-driven-spawn
    pattern, done with a plain in-workflow timer rather than a Schedule.
  - Somewhere in the middle, watch the worker's log: after
    DEMO_FORCE_CAN_AFTER_N_BATCHES batches, MainWorkflow will
    Continue-As-New. Look at the Temporal UI (localhost:8233 by default)
    for this workflow ID — you'll see the Run ID change while the
    Workflow ID stays constant, and any still-running children will
    keep going, untouched, because of ParentClosePolicy.ABANDON.

This script intentionally does NOT wait for MainWorkflow.result() — Main
is designed to run for a very long time in the real design (here it will
keep going until you stop the worker), so waiting on it would just hang
the script. Instead we let it run and separately exercise a couple of
interactions against it.
"""

import asyncio

from temporalio.client import Client

from main_workflow import MainWorkflow
from shared import MainWorkflowInput
from worker import TASK_QUEUE


async def main() -> None:
    client = await Client.connect("localhost:7233")

    main_workflow_id = "batch-orchestration-demo"

    handle = await client.start_workflow(
        MainWorkflow.run,
        MainWorkflowInput(process_id="demo-process-001"),
        id=main_workflow_id,
        task_queue=TASK_QUEUE,
    )
    print(f"Started MainWorkflow: {handle.id}")

    # --- Exercise cancellation of a specific child ---
    # Batch A's children are named "batch-A-0", "batch-A-1", "batch-A-2".
    # long_running_step_activity takes ~5 seconds to complete (5 steps,
    # ~1s each) once it starts. We fire the cancel signal almost
    # immediately so it reliably lands on a genuinely in-progress
    # activity rather than racing its normal completion — if this sleep
    # were much longer (e.g. 3+ seconds), the activity could easily
    # finish first and there would be nothing left to cancel.
    await asyncio.sleep(0.5)
    await handle.signal(MainWorkflow.cancel_stalled_child, "batch-A-2")
    print("Signaled MainWorkflow to cancel batch-A-2 (while its activity should still be mid-run)")

    # Give the cancellation time to actually propagate and for Main to
    # finish processing Batch A (including the now-cancelled child)
    # before we query — otherwise the query below might run before
    # Batch A has settled either way.
    await asyncio.sleep(4)

    # --- Exercise the QUERY path ---
    # StateReadingChildWorkflow demonstrates a CHILD resolving its
    # parent's ID and querying it directly. This starter script instead
    # queries Main from the client side, just to show the same query
    # handler working — to see StateReadingChildWorkflow exercise this
    # from within a real child, spawn it from inside MainWorkflow the
    # same way _spawn_batch_join_all spawns CohortMemberWorkflow.
    active = await handle.query(MainWorkflow.get_active_batch_ids)
    print(f"MainWorkflow reports active batches: {active}")

    print("\nMainWorkflow is now running long-term in the background.")
    print(f"Watch it in the Temporal UI, workflow ID: {main_workflow_id}")
    print("Leave the worker running — Main will Continue-As-New on its own after a couple of batches.")


if __name__ == "__main__":
    asyncio.run(main())