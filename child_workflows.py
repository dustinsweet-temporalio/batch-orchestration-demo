"""
Child workflow types for the long-running batch orchestration demo.

Three small, focused child workflows, each demonstrating ONE thing clearly
rather than one child workflow trying to demonstrate everything at once:

    CohortMemberWorkflow      - the "ordinary" child: runs a heartbeating
                                 long activity, then reports an outcome.
                                 Used in BOTH fan-out flavors in MainWorkflow.

    ConsultingChildWorkflow   - a child that hits trouble mid-run, consults
                                its PARENT via signal-and-wait, and resumes
                                based on the parent's reply.

    StateReadingChildWorkflow - a child that QUERIES its parent's state
                                rather than messaging it — the recommended
                                pattern for a child that just needs to READ
                                shared state without mutating anything or
                                waiting on a round trip.

All three resolve their parent's identity the same way:
    workflow.info().parent.workflow_id
That single call is what makes "child talks to parent" possible without
ever being told the parent's ID explicitly as an input.

A DELIBERATE DESIGN NOTE ON SIGNAL/QUERY NAMES:
This file signals and queries MainWorkflow using STRING NAMES
("child_reported", "consult_request", "get_active_batch_ids") via
workflow.get_external_workflow_handle(...) rather than importing MainWorkflow
and using the typed workflow.get_external_workflow_handle_for(...). Either
works — the typed version just needs a real method reference, which would
force this file to import main_workflow.py while main_workflow.py needs to
import THIS file to start these children, a circular import. Using string
names (matching each handler's declared name in main_workflow.py) sidesteps
that cleanly and is equally correct — it's the same mechanism the SDK
supports for signaling a workflow "defined in another language." Match the
string exactly to the handler's declared name or the call will silently go
nowhere.
"""

from datetime import timedelta

from temporalio import workflow
from temporalio.exceptions import ActivityError, is_cancelled_exception

with workflow.unsafe.imports_passed_through():
    from activities import long_running_step_activity
    from shared import ChildOutcome, ChildResult, ConsultReply, ConsultRequest


@workflow.defn
class CohortMemberWorkflow:
    """
    The ordinary batch member: does one heartbeating long activity, then
    returns a ChildResult.

    USAGE MODES (both are demonstrated in MainWorkflow, same child type):
      - Fan-out-and-join: Main awaits this workflow's RETURN VALUE directly
        (via asyncio.gather over several child handles). No signal needed.
      - Fan-out-first-to-react: Main does NOT await the return value at
        start time. Instead, after finishing, this workflow explicitly
        SIGNALS Main with its ChildResult, and Main's handler decides what
        happens next by inspecting that result's `outcome` — branching on
        what came back, not simply "whoever finishes first wins."
    """

    @workflow.run
    async def run(self, child_id: str, batch_id: str, signal_parent_on_finish: bool) -> ChildResult:
        # If this child's activity is cancelled (see MainWorkflow's
        # cancel_stalled_child), execute_activity raises ActivityError with
        # a CancelledError cause. Letting that propagate uncaught would fail
        # this whole child workflow AND produce a noisy unhandled-exception
        # traceback in the worker log. Catching it here instead lets the
        # child exit cleanly, reporting itself as INVALID — which is exactly
        # the semantic we want ("this one didn't finish, don't retry it,
        # escalate instead") and keeps the log to a single readable line.
        try:
            result_text = await workflow.execute_activity(
                long_running_step_activity,
                child_id,
                start_to_close_timeout=timedelta(minutes=15),
                heartbeat_timeout=timedelta(seconds=20),
            )
        except ActivityError as err:
            if is_cancelled_exception(err):
                workflow.logger.info(f"{child_id}: activity cancelled — reporting as invalid")
                cancelled_result = ChildResult(
                    child_id=child_id,
                    batch_id=batch_id,
                    outcome=ChildOutcome.INVALID,
                    detail="cancelled before completion",
                )
                if signal_parent_on_finish:
                    parent_id = workflow.info().parent.workflow_id
                    parent_handle = workflow.get_external_workflow_handle(parent_id)
                    await parent_handle.signal("child_reported", cancelled_result)
                return cancelled_result
            raise  # a genuine (non-cancellation) activity failure — let it propagate

        # Toy outcome logic standing in for real business rules. Kept
        # deterministic off of child_id alone, since this is workflow
        # code and must replay identically every time.
        if "invalid" in child_id:
            outcome = ChildOutcome.INVALID
        elif int(child_id[-1]) % 2 == 0:
            outcome = ChildOutcome.NEEDS_RETRY
        else:
            outcome = ChildOutcome.SUCCESS

        result = ChildResult(child_id=child_id, batch_id=batch_id, outcome=outcome, detail=result_text)

        if signal_parent_on_finish:
            # Resolve the parent's workflow ID directly off our own info —
            # this is the whole trick. Nobody handed us this ID for this
            # purpose; Temporal already knows who spawned us.
            parent_id = workflow.info().parent.workflow_id
            parent_handle = workflow.get_external_workflow_handle(parent_id)
            await parent_handle.signal("child_reported", result)

        return result


@workflow.defn
class ConsultingChildWorkflow:
    """
    A child that hits a problem it isn't sure how to handle, asks its
    PARENT to decide, and resumes based on the answer — via signal-and-wait.

    Why signal-and-wait and not Update: Update is request/response and
    BLOCKS (and must be launched from an Activity on the caller's side,
    not workflow code directly, if calling cross-workflow), whereas
    signal-and-wait is fire-and-forget in each direction and non-blocking
    on the workflow event loop. This demo builds signal-and-wait as the
    real implementation. If you want Update's request/response semantics
    later (e.g. because you want the caller to see a typed rejection), the
    building block is: an Activity on the child's side holding a
    temporalio.client.Client that calls client.execute_update(...) on
    Main — you cannot call an Update directly from workflow code onto
    another workflow.
    """

    def __init__(self) -> None:
        self._reply: ConsultReply | None = None

    @workflow.run
    async def run(self, child_id: str) -> str:
        # ... pretend some steps ran here and then hit a problem ...
        problem_encountered = "activity failed: dependent record incomplete"

        parent_id = workflow.info().parent.workflow_id
        parent_handle = workflow.get_external_workflow_handle(parent_id)

        request = ConsultRequest(
            child_id=child_id,
            problem=problem_encountered,
            is_recoverable_guess=True,
        )
        await parent_handle.signal("consult_request", request)

        # Block THIS child (not Main!) until our own signal handler below
        # is given a reply. Main keeps servicing everyone else the whole
        # time this child is waiting — that's the entire point of doing
        # this as signal-and-wait rather than something synchronous.
        await workflow.wait_condition(lambda: self._reply is not None)

        if self._reply.should_retry:
            return f"{child_id}: retried after consult — {self._reply.reason}"
        return f"{child_id}: stopped after consult — {self._reply.reason}"

    @workflow.signal
    def consult_reply(self, reply: ConsultReply) -> None:
        """Main signals this back once it has decided. See MainWorkflow.consult_request."""
        self._reply = reply


@workflow.defn
class StateReadingChildWorkflow:
    """
    Demonstrates a key rule for state sharing: children should NOT talk to
    each other directly, and should NOT try to mutate the parent's state —
    they should QUERY the parent (a read-only, synchronous operation) when
    they just need to know something the parent already knows.

    Kept intentionally the simplest of the three child workflows — it
    exists to isolate ONE thing (resolving the parent handle and calling
    .query(...) on it) without any other pattern mixed in.
    """

    @workflow.run
    async def run(self, child_id: str) -> str:
        parent_id = workflow.info().parent.workflow_id
        parent_handle = workflow.get_external_workflow_handle(parent_id)

        # A query is synchronous and read-only — no signal, no waiting on a
        # reply signal, no risk of mutating Main's state. Plain request/response.
        active_batches: list[str] = await parent_handle.query("get_active_batch_ids")

        return f"{child_id}: parent reports {len(active_batches)} active batch(es): {active_batches}"