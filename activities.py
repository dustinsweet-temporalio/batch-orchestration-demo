"""
Activities for the long-running batch orchestration demo.

The activity worth reading closely is `long_running_step_activity` — it
demonstrates all THREE reasons to heartbeat anything that runs longer
than a few seconds:

    1. Liveness       - tells the server the worker is still alive and working.
    2. Checkpointing  - the heartbeat payload lets a retry resume from the
                         last completed step instead of starting over.
    3. Cancellation    - heartbeating is the ONLY back-channel Temporal has
                         to deliver a cancellation request into a running
                         activity. No heartbeat = no way to tell the activity
                         "please stop" until its timeout finally elapses.
"""

import asyncio

from temporalio import activity
from temporalio.exceptions import ApplicationError

from shared import ConsultRequest, HeartbeatCheckpoint


# A believable multi-step pipeline. Each step takes real time (seconds
# here, stands in for activities that might run for many minutes in
# production), so this is exactly the shape of activity that should never
# run without heartbeating once it leaves toy-demo territory.
PIPELINE_STEPS = [
    "fetch_item_context",
    "validate_item",
    "run_primary_processing",
    "persist_result",
    "emit_completion_event",
]


@activity.defn
async def long_running_step_activity(child_id: str) -> str:
    """
    Runs PIPELINE_STEPS in order, heartbeating a checkpoint after each step.

    Resuming from a checkpoint: if this activity is retried (worker crash,
    timeout, whatever), `activity.info().heartbeat_details` will contain the
    LAST HeartbeatCheckpoint this attempt (or a prior attempt) recorded. We
    read that back and skip every step already marked complete — this is
    the mechanism that lets the next worker to pick up the retry avoid
    redoing steps that already finished.

    Cancellation: after each step, we check activity.is_cancelled() (backed
    by the same heartbeat channel) and raise if a cancellation request came
    in — this is what lets `await handle.cancel()` on the child workflow (see
    MainWorkflow's cancel_stalled_child) actually stop real in-progress work,
    not just mark the workflow cancelled in name only.
    """
    info = activity.info()

    # --- Resume-from-checkpoint ---
    # heartbeat_details is a tuple of whatever you last passed to
    # activity.heartbeat(...); it survives a retry of THIS SAME activity
    # execution (not across a completely new activity call).
    resume_from = 0
    if info.heartbeat_details:
        last_checkpoint: HeartbeatCheckpoint = info.heartbeat_details[0]
        resume_from = last_checkpoint.steps_completed
        activity.logger.info(
            f"[{child_id}] resuming after retry — already completed "
            f"{resume_from} step(s), last was '{last_checkpoint.last_step_name}'"
        )

    for i, step_name in enumerate(PIPELINE_STEPS):
        if i < resume_from:
            continue  # already done in a prior attempt — don't redo it

        # Simulate the real work this step does.
        #
        # The try/except around this sleep matters for log hygiene: when a
        # cancellation arrives, Temporal cancels whatever this activity is
        # currently awaiting, so asyncio.CancelledError is raised right
        # HERE — mid-sleep — before we ever reach the activity.is_cancelled()
        # check further down. If we let that bare CancelledError escape
        # uncaught, the SDK logs a full unhandled-exception traceback plus
        # an "ActivityError exception in shielded future" ERROR line. That's
        # noisy and reads like a crash even though it's a perfectly normal
        # cancellation. Catching it, logging our own one-line message, and
        # re-raising gives the SDK the same clean cancellation outcome with
        # none of the alarming traceback spam.
        try:
            await asyncio.sleep(1)
        except asyncio.CancelledError:
            activity.logger.info(
                f"[{child_id}] cancelled during step '{step_name}' "
                f"({i} of {len(PIPELINE_STEPS)} steps had completed) — cleaning up and stopping"
            )
            # ... any real cleanup for this activity would go here ...
            raise  # re-raise so Temporal still records this as cancelled

        # Heartbeat AFTER finishing the step, carrying the checkpoint.
        # This single call does double duty: it's the liveness signal AND
        # the checkpoint write. The server stores this payload durably.
        activity.heartbeat(HeartbeatCheckpoint(steps_completed=i + 1, last_step_name=step_name))

        # A second, complementary cancellation check. This one catches the
        # case where the cancellation request lands BETWEEN steps rather
        # than mid-sleep — i.e. it arrived on the response to the heartbeat
        # we just sent. Both paths are needed: the try/except above handles
        # "cancelled while working," this handles "cancelled while idle
        # between units of work."
        if activity.is_cancelled():
            activity.logger.info(f"[{child_id}] cancellation received after step '{step_name}' — cleaning up")
            raise ApplicationError(f"{child_id} cancelled during '{step_name}'", non_retryable=True)

    return f"{child_id}: completed all {len(PIPELINE_STEPS)} steps"


@activity.defn
async def analyze_consult_activity(request: ConsultRequest) -> bool:
    """
    The real "should we retry this?" business logic for a child that
    consults its parent mid-run. This is deliberately an Activity, not
    code inline in Main's signal handler — Main's handler should only
    ever update state and set a flag; any real computation (this could
    just as easily be an LLM call) belongs here so it runs off the
    workflow's single logical thread.
    """
    await asyncio.sleep(0.5)  # stand-in for real analysis / LLM call
    # Toy rule: trust the child's own guess, unless it explicitly flagged
    # something structurally invalid, which is never recoverable.
    if "invalid" in request.problem.lower():
        return False
    return request.is_recoverable_guess


@activity.defn
async def notify_ops_of_escalation(child_id: str, reason: str) -> None:
    """A short, ordinary activity — the 'escalate' branch's side effect."""
    activity.logger.info(f"ESCALATION: {child_id} needs human attention — {reason}")
    await asyncio.sleep(0.1)