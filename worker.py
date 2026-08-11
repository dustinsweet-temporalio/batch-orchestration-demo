"""
Worker process for the long-running batch orchestration demo.

Run this in one terminal (after `temporal server start-dev` is running in
another), then run starter.py in a third terminal.

Registers every workflow and activity type used anywhere in this demo.
All workers listening on a given Task Queue must have identical
registrations — there's only one worker here, so that's trivially
satisfied, but it's worth knowing this is a real constraint the moment
you add a second worker process for this same Task Queue.
"""

import asyncio
import logging

from temporalio.client import Client
from temporalio.worker import Worker


class SuppressExpectedCancellationNoise(logging.Filter):
    """
    Drops the two log records the SDK emits when an activity is cancelled.

    Why this is needed, and why it's a FILTER rather than a level change:
    cancelling an activity is a normal, intended operation in this demo
    (see MainWorkflow.cancel_stalled_child). When it happens, the activity's
    `await asyncio.sleep(...)` raises asyncio.CancelledError, our own handler
    in activities.py catches it, logs one clean line, and re-raises — the
    re-raise being REQUIRED so Temporal records the cancellation correctly.
    That re-raise is what makes the SDK log "Completing activity as failed"
    with a full traceback, plus an "exception in shielded future" record.
    Both are emitted from inside the SDK, above our handler, so they can't
    be prevented from application code.

    A blunt logger.setLevel() won't work here: the SDK's noise and this
    demo's own useful messages share the same logger names
    ("temporalio.activity", "temporalio.workflow"), and the noise is at a
    HIGHER level (WARNING/ERROR) than the messages worth keeping (INFO).
    Filtering on message content is the only way to drop one and keep the
    other.

    NOTE: this suppresses these records for ALL cancellations, including
    unexpected ones. That's an acceptable tradeoff in a demo where
    cancellation is a deliberately exercised feature; in production you'd
    more likely leave these visible, or narrow the match further.
    """

    NOISE_FRAGMENTS = (
        "Completing activity as failed",
        "exception in shielded future",
    )

    def filter(self, record: logging.LogRecord) -> bool:
        message = record.getMessage()
        return not any(fragment in message for fragment in self.NOISE_FRAGMENTS)

from activities import (
    analyze_consult_activity,
    long_running_step_activity,
    notify_ops_of_escalation,
)
from child_workflows import (
    CohortMemberWorkflow,
    ConsultingChildWorkflow,
    StateReadingChildWorkflow,
)
from main_workflow import MainWorkflow

TASK_QUEUE = "batch-orchestration-demo-task-queue"


async def main() -> None:
    logging.basicConfig(level=logging.INFO)

    # Attach the noise filter to the two loggers the SDK uses for
    # cancellation reporting. Our own activity/workflow log lines flow
    # through these same loggers and are deliberately left untouched.
    noise_filter = SuppressExpectedCancellationNoise()
    for logger_name in ("temporalio.activity", "temporalio.worker._workflow_instance"):
        logging.getLogger(logger_name).addFilter(noise_filter)

    client = await Client.connect("localhost:7233")

    worker = Worker(
        client,
        task_queue=TASK_QUEUE,
        workflows=[
            MainWorkflow,
            CohortMemberWorkflow,
            ConsultingChildWorkflow,
            StateReadingChildWorkflow,
        ],
        activities=[
            long_running_step_activity,
            analyze_consult_activity,
            notify_ops_of_escalation,
        ],
    )

    print(f"Worker started, listening on task queue '{TASK_QUEUE}'. Ctrl+C to stop.")
    await worker.run()


if __name__ == "__main__":
    asyncio.run(main())