"""
MainWorkflow — an entity/orchestrator workflow for a long-running batch
process: a single parent that lives a long time, fans out to batches of
child workflows, reacts to whichever finishes first, spawns further
batches on a schedule, and periodically checkpoints itself via
Continue-As-New.

This ONE class demonstrates a set of patterns that come up constantly in
any design with this shape:

  1. Continue-As-New, done correctly:
       - ParentClosePolicy.ABANDON on every child start
       - draining signal/update handlers before continuing
         (workflow.wait_condition(workflow.all_handlers_finished))
       - recomputing timer DEADLINES (not durations) across the CAN
         boundary
       - carrying MainWorkflowState forward explicitly as the new run's input
       - using is_continue_as_new_suggested() rather than a hardcoded
         iteration count

  2. Two different fan-out/fan-in flavors:
       - Flavor 1: fan-out-and-join-on-all-complete (see spawn_batch_join_all)
       - Flavor 2: fan-out-with-first-to-react-and-branch
         (see spawn_batch_first_to_react + the child_reported handler)

  3. A TIMER in the parent (not the Schedules feature) driving a later
     spawn. This is the right tool specifically when the identity or
     contents of the next batch aren't knowable until the timer fires —
     a Schedule, created once ahead of time, has no visibility into that
     outcome. See _maybe_fire_scheduled_spawn and the CAN-safe deadline
     handling.

  4. Consult-and-resume for a struggling child, and a Query handler for a
     child that just needs to READ shared state. See consult_request /
     get_active_batch_ids.

  5. Cancelling a specific, still-running child from Main. See
     cancel_stalled_child.

Read this file top to bottom — the __init__/run/signal-handler/query-handler
ordering below is deliberately the order you should reason about them in.
"""

import asyncio
from datetime import datetime, timedelta

from temporalio import workflow
from temporalio.workflow import ParentClosePolicy

with workflow.unsafe.imports_passed_through():
    from child_workflows import (
        CohortMemberWorkflow,
        ConsultingChildWorkflow,
        StateReadingChildWorkflow,
    )
    from shared import (
        BatchRecord,
        ChildOutcome,
        ChildResult,
        ConsultReply,
        ConsultRequest,
        MainWorkflowInput,
        MainWorkflowState,
    )
    from activities import analyze_consult_activity, notify_ops_of_escalation


# How far out the timer-driven spawn is armed for. In a real long-running
# process this might be weeks or months; here it's compressed to seconds
# so you can watch a full CAN cycle happen in a single local run. The
# PATTERN is identical at either time scale — only this one constant
# would change for production.
SCHEDULED_SPAWN_DELAY = timedelta(seconds=20)

# Deliberately tiny, so you will actually SEE a Continue-As-New happen when
# you run this demo locally, instead of needing tens of thousands of events
# to trigger the SDK's real suggestion. In production you would NOT set
# this yourself — you'd just call workflow.info().is_continue_as_new_suggested()
# and trust the real thresholds.
DEMO_FORCE_CAN_AFTER_N_BATCHES = 2


@workflow.defn
class MainWorkflow:
    def __init__(self) -> None:
        # --- Live, in-memory working state for the CURRENT run only. ---
        self._state = MainWorkflowState()
        self._process_id: str = ""

        # --- Signal inboxes. Handlers below ONLY set these — they never
        #     spawn children or call continue_as_new directly. That work
        #     happens in the main run() loop, which is what keeps this
        #     workflow CAN-safe (see the big comment on that rule below). ---
        self._pending_child_reports: list[ChildResult] = []
        self._pending_consults: list[ConsultRequest] = []
        self._batches_spawned_this_run = 0

    # ------------------------------------------------------------------
    # MAIN ENTRY POINT
    # ------------------------------------------------------------------

    @workflow.run
    async def run(self, input: MainWorkflowInput) -> str:
        self._process_id = input.process_id

        if input.resume_state is not None:
            # We were just Continue-As-New'd. Pick up exactly where the
            # last run left off — this dict/record state is EVERYTHING
            # that survives a CAN boundary; nothing else does.
            self._state = input.resume_state
            self._state.log(f"[resumed via CAN] process_id={self._process_id}")
        else:
            self._state.log(f"[fresh start] process_id={self._process_id}")
            # Kick off the very first batch immediately using the
            # fan-out-and-join-on-all-complete flavor (Flavor 1).
            await self._spawn_batch_join_all(batch_id="batch-A", size=3)

            # Arm the first timer-driven spawn. Note we store a concrete
            # DEADLINE (an ISO datetime), not a duration — this is the
            # single most important habit for making timers CAN-safe.
            deadline = workflow.now() + SCHEDULED_SPAWN_DELAY
            self._state.next_scheduled_spawn_at = deadline.isoformat()
            self._state.log(f"armed scheduled spawn for {deadline.isoformat()}")

        # ------------------------------------------------------------
        # THE MAIN LOOP.
        #
        # This is the "react to signals, but never block" shape. Every
        # iteration we wait for ANY of: a child reporting in, a consult
        # request arriving, the scheduled-spawn deadline arriving, or a
        # Continue-As-New becoming advisable. Nothing here awaits a
        # SPECIFIC child directly — that's what would create the
        # blocking Main is explicitly designed to avoid.
        #
        # CRITICAL: wait_condition's lambda is only RE-EVALUATED when
        # something else wakes the workflow up (a signal, a child
        # resolving, an existing timer firing) — it does NOT poll on its
        # own just because wall-clock time passes. A bare comparison like
        # `workflow.now() >= deadline` inside the lambda, with no
        # corresponding timeout passed to wait_condition, will never
        # itself cause a wake-up: if nothing else happens to occur, the
        # workflow will sit parked forever even after the deadline has
        # long since passed, because nothing ever asked the SDK to
        # schedule a real Temporal timer for that moment. This is exactly
        # what happened here originally, and it's why explicitly passing
        # `timeout=` below (computed fresh each iteration) is required —
        # that's what causes the SDK to actually register a durable
        # timer and wake the workflow when it fires, even if nothing
        # else happens in the meantime.
        # ------------------------------------------------------------
        while True:
            deadline_dt = (
                datetime.fromisoformat(self._state.next_scheduled_spawn_at)
                if self._state.next_scheduled_spawn_at
                else None
            )
            wait_timeout = None
            if deadline_dt is not None:
                remaining = deadline_dt - workflow.now()
                # Never pass a negative/zero timeout; wait_condition would
                # reject it. If we're already past the deadline (e.g. right
                # after a CAN resume), wake up virtually immediately instead.
                wait_timeout = max(remaining, timedelta(milliseconds=1))

            try:
                await workflow.wait_condition(
                    lambda: (
                        bool(self._pending_child_reports)
                        or bool(self._pending_consults)
                        or (deadline_dt is not None and workflow.now() >= deadline_dt)
                        or workflow.info().is_continue_as_new_suggested()
                    ),
                    timeout=wait_timeout,
                )
            except asyncio.TimeoutError:
                # This is the NORMAL, expected way the scheduled-spawn
                # deadline wakes us up when nothing else happens to occur
                # first: the timeout we computed above elapses, wait_condition
                # raises, and we fall through into the same drain logic
                # below exactly as if the lambda had returned True. This is
                # not an error — it's the deadline doing its job.
                pass

            # Drain whatever woke us up. All of these are safe to run from
            # the main loop (not from inside a handler) — that's the rule.
            await self._drain_child_reports()
            await self._drain_consults()
            await self._maybe_fire_scheduled_spawn()

            if (
                workflow.info().is_continue_as_new_suggested()
                or self._batches_spawned_this_run >= DEMO_FORCE_CAN_AFTER_N_BATCHES
            ):
                await self._continue_as_new_safely()
                # continue_as_new() below never returns — this line is
                # unreachable, included only so the shape of the code is
                # obvious to a reader who hasn't seen this before.
                return "unreachable"

    # ------------------------------------------------------------------
    # FLAVOR 1: FAN-OUT AND JOIN ON ALL COMPLETE
    # ------------------------------------------------------------------

    async def _spawn_batch_join_all(self, batch_id: str, size: int) -> None:
        """
        The "default" Temporal pattern: fan out N children, then WAIT FOR
        ALL OF THEM before doing anything else. Uses
        workflow.execute_child_workflow(...) — NOT start_child_workflow(...)
        — because execute_child_workflow starts the child AND resolves
        directly to its return value in one coroutine. That's the right
        tool here since we never need a handle to signal or cancel these
        children before they finish; we only want their final results.
        (Contrast with _spawn_batch_first_to_react below, which DOES need
        start_child_workflow, precisely because it does NOT wait for
        completion and has no handle to hold onto anyway — the child
        signals back on its own instead.)

        Note this is the ONE place in MainWorkflow that blocks on children
        finishing — and that's fine, because it's an intentional, bounded
        wait for a specific known batch, not the open-ended "wait for
        whatever, whenever" shape the rest of Main is built to avoid.
        """
        child_ids = [f"{batch_id}-{i}" for i in range(size)]
        self._state.batches[batch_id] = BatchRecord(batch_id=batch_id, child_ids=child_ids)
        self._state.active_child_count += size

        self._state.log(f"{batch_id}: spawned {size} children (join-all flavor), awaiting all...")

        # Build the list of execute_child_workflow(...) coroutines EAGERLY
        # (a list comprehension) before handing them to asyncio.gather.
        # This matches the canonical pattern in Temporal's own docs
        # (docs.temporal.io/design-patterns/child-workflows) exactly.
        result_coros = [
            workflow.execute_child_workflow(
                CohortMemberWorkflow.run,
                args=[child_id, batch_id, False],  # False = don't signal, we're awaiting directly
                id=f"{workflow.info().workflow_id}-{child_id}",
                parent_close_policy=ParentClosePolicy.ABANDON,
            )
            for child_id in child_ids
        ]
        # return_exceptions=True is deliberate: if one child in this batch
        # is cancelled (see cancel_stalled_child) or otherwise fails,
        # asyncio.gather's DEFAULT behavior is to propagate that single
        # exception immediately and abandon waiting on the rest — which
        # would take down this whole batch over one child's cancellation.
        # We want the other children to keep running and reporting in
        # normally; only the cancelled/failed child's own slot in
        # `results` becomes an exception object, handled just below.
        raw_results = await asyncio.gather(*result_coros, return_exceptions=True)

        results: list[ChildResult] = []
        for child_id, r in zip(child_ids, raw_results):
            if isinstance(r, BaseException):
                self._state.log(f"{child_id}: did not complete normally ({type(r).__name__}) — treating as invalid")
                results.append(ChildResult(child_id=child_id, batch_id=batch_id, outcome=ChildOutcome.INVALID, detail=str(r)))
            elif isinstance(r, ChildResult):
                results.append(r)
            else:
                # DEFENSIVE: execute_child_workflow did not return a
                # ChildResult and did not raise. This means Temporal's
                # data converter did not resolve the return type hint to
                # ChildResult and handed back the raw decoded payload
                # instead (commonly a dict, occasionally something else
                # depending on SDK version and call shape). Rather than
                # let a confusing AttributeError surface deep inside a
                # log line several statements later, fail HERE with the
                # actual type and value, so this is diagnosable in one
                # look instead of by inference.
                workflow.logger.warn(
                    f"{child_id}: execute_child_workflow returned unexpected type "
                    f"{type(r).__name__} instead of ChildResult: {r!r}"
                )
                raise ApplicationError(
                    f"{child_id}: expected ChildResult from execute_child_workflow, "
                    f"got {type(r).__name__}: {r!r}. This usually means the return "
                    f"type hint on CohortMemberWorkflow.run was not resolved by the "
                    f"data converter — see the comment above this block.",
                    non_retryable=True,
                )

        for r in results:
            self._state.batches[batch_id].completed_child_ids.append(r.child_id)
            self._state.active_child_count -= 1
        self._state.log(f"{batch_id}: all {size} children complete — outcomes: {[r.outcome for r in results]}")
        self._batches_spawned_this_run += 1

    # ------------------------------------------------------------------
    # FLAVOR 2: FAN-OUT, FIRST TO REACT, BRANCH ON WHAT IT SAYS
    # ------------------------------------------------------------------

    async def _spawn_batch_first_to_react(self, batch_id: str, size: int) -> None:
        """
        Fan out N children WITHOUT waiting for any of them, and let
        whichever one finishes first drive what happens next — but,
        crucially, NOT by simply gating on "first signal wins, ignore the
        rest." Main's signal handler (child_reported, below) looks at the
        REPORTED OUTCOME and branches, because in real designs the choice
        of what happens next is rarely a pure race — it usually depends
        on the content of the result, not just its arrival order.

        This function only spawns; all the branching logic lives in
        child_reported + _drain_child_reports, because handlers should
        set state/flags and the main loop should act on them — never the
        reverse.
        """
        child_ids = [f"{batch_id}-{i}" for i in range(size)]
        self._state.batches[batch_id] = BatchRecord(batch_id=batch_id, child_ids=child_ids)
        self._state.active_child_count += size

        for child_id in child_ids:
            await workflow.start_child_workflow(
                CohortMemberWorkflow.run,
                args=[child_id, batch_id, True],  # True = signal Main when done; Main won't await this directly
                id=f"{workflow.info().workflow_id}-{child_id}",
                parent_close_policy=ParentClosePolicy.ABANDON,
            )
            # Deliberately NOT awaiting completion and NOT gathering the
            # handles — that's what makes this non-blocking. Main moves
            # on immediately after each fire-and-forget start.

        self._state.log(f"{batch_id}: spawned {size} children (first-to-react flavor), NOT waiting")
        self._batches_spawned_this_run += 1

    @workflow.signal
    def child_reported(self, result: ChildResult) -> None:
        """
        Signal handler for the first-to-react flavor. NOTE what this does
        and does NOT do: it only appends to a list and returns. It does
        NOT spawn a new batch, does NOT call an activity, and does NOT
        call continue_as_new. All of that happens in _drain_child_reports,
        called from the main loop. Keeping handlers this thin is what
        keeps Main safe to Continue-As-New at any time.
        """
        self._pending_child_reports.append(result)

    async def _drain_child_reports(self) -> None:
        while self._pending_child_reports:
            result = self._pending_child_reports.pop(0)
            batch = self._state.batches.get(result.batch_id)
            if batch is None:
                continue  # report for a batch we no longer track (post-CAN edge case) — ignore safely

            batch.completed_child_ids.append(result.child_id)
            self._state.active_child_count -= 1

            if batch.gated:
                # Not the first reporter for this batch — this is exactly
                # a "bookkeeping only" report. We've already recorded
                # completion above; nothing else to do.
                self._state.log(f"{result.child_id}: reported {result.outcome} (batch already gated, no-op)")
                continue

            # First report for this batch. THIS is where we branch on the
            # outcome's CONTENT, not just "who signaled first."
            batch.gated = True
            self._state.log(f"{result.child_id}: FIRST to report for {batch.batch_id} — outcome={result.outcome}")

            if result.outcome == ChildOutcome.SUCCESS:
                # Clean success — move things forward with a new batch.
                next_id = f"batch-{chr(ord(batch.batch_id[-1]) + 1)}"
                await self._spawn_batch_first_to_react(next_id, size=3)
            elif result.outcome == ChildOutcome.NEEDS_RETRY:
                # Transient issue — try again with a fresh batch, same
                # mechanism, different identity (strategy can legitimately
                # differ from one batch to the next).
                next_id = f"batch-{chr(ord(batch.batch_id[-1]) + 1)}-retry"
                await self._spawn_batch_first_to_react(next_id, size=3)
            elif result.outcome == ChildOutcome.INVALID:
                # Nothing to retry; escalate instead of spawning.
                await workflow.execute_activity(
                    notify_ops_of_escalation,
                    args=[result.child_id, "item invalid — needs manual review"],
                    start_to_close_timeout=timedelta(seconds=10),
                )

    # ------------------------------------------------------------------
    # TIMER-DRIVEN SPAWN, CONTINUE-AS-NEW SAFE
    # ------------------------------------------------------------------

    async def _maybe_fire_scheduled_spawn(self) -> None:
        """
        Why a timer in Main rather than the Schedules feature: the
        identity and even the WORKFLOW TYPE of the next batch's children
        can depend on outcomes that aren't known until this deadline
        actually arrives — a Schedule is created once, ahead of time,
        with no visibility into that. A plain in-workflow timer, checked
        here in the main loop, has full access to Main's live state at
        the moment it fires, which is exactly what this design needs.
        """
        if self._state.next_scheduled_spawn_at is None:
            return
        deadline = datetime.fromisoformat(self._state.next_scheduled_spawn_at)
        if workflow.now() < deadline:
            return

        self._state.log(f"scheduled spawn deadline reached ({deadline.isoformat()}) — spawning batch-C")
        self._state.next_scheduled_spawn_at = None  # consumed — don't fire again
        await self._spawn_batch_join_all(batch_id="batch-C", size=3)

    # ------------------------------------------------------------------
    # CONSULT-AND-RESUME — SIGNAL, NOT UPDATE
    # ------------------------------------------------------------------

    @workflow.signal
    def consult_request(self, request: ConsultRequest) -> None:
        """
        Thin handler, same discipline as child_reported: just record the
        request. The real analysis happens in _drain_consults via an
        Activity, called from the main loop — never synchronously here.
        """
        self._pending_consults.append(request)

    async def _drain_consults(self) -> None:
        while self._pending_consults:
            request = self._pending_consults.pop(0)

            # The real decision logic lives in an Activity (could just as
            # easily be an LLM call) — not inline here — so it runs off
            # Main's single logical thread and doesn't stall anything else
            # Main needs to do while the analysis is in flight.
            should_retry = await workflow.execute_activity(
                analyze_consult_activity,
                request,
                start_to_close_timeout=timedelta(seconds=30),
            )

            reply = ConsultReply(
                should_retry=should_retry,
                reason="recoverable per analysis" if should_retry else "not recoverable — stopping",
            )

            child_handle = workflow.get_external_workflow_handle(request.child_id)
            await child_handle.signal(ConsultingChildWorkflow.consult_reply, reply)
            self._state.log(f"{request.child_id}: consult resolved — should_retry={should_retry}")

    # ------------------------------------------------------------------
    # QUERY HANDLER — for StateReadingChildWorkflow
    # ------------------------------------------------------------------

    @workflow.query
    def get_active_batch_ids(self) -> list[str]:
        """
        Read-only, synchronous. A child that just needs to know what Main
        currently sees should call THIS, not signal Main and not try to
        read some shared datastore both sides poll. Queries can never
        mutate workflow state — the SDK enforces that; note this handler
        doesn't even try to touch self._state's contents.
        """
        return [bid for bid, b in self._state.batches.items() if not all(
            cid in b.completed_child_ids for cid in b.child_ids
        )]

    # ------------------------------------------------------------------
    # CANCELLING A SPECIFIC CHILD FROM MAIN
    # ------------------------------------------------------------------

    @workflow.signal
    def cancel_stalled_child(self, workflow_id_suffix: str) -> None:
        """
        Demonstrates cancelling ONE specific still-running child without
        touching anything else Main is doing. This reaches the child via
        the exact same get_external_workflow_handle(...).cancel() call you
        would use for any external workflow — parent or not, the mechanism
        is identical. Handler stays thin: it fires the cancel request and
        returns; it does not wait for the cancellation to be observed.
        """
        full_child_id = f"{workflow.info().workflow_id}-{workflow_id_suffix}"
        handle = workflow.get_external_workflow_handle(full_child_id)
        workflow.logger.info(f"requesting cancellation of {full_child_id}")
        asyncio.ensure_future(handle.cancel())
        # NOTE: the child's Activity must be HEARTBEATING for this
        # cancellation request to actually reach in-progress work inside
        # it (see activities.long_running_step_activity's activity.is_cancelled()
        # check) — without a heartbeat channel, Temporal has no way to
        # deliver this into a running activity until its timeout elapses.

    # ------------------------------------------------------------------
    # CONTINUE-AS-NEW, WITH EVERY GOTCHA HANDLED
    # ------------------------------------------------------------------

    async def _continue_as_new_safely(self) -> None:
        """
        Read this method as a checklist, not just code — skipping any ONE
        of these steps is the kind of sharp edge that bites a long-running
        entity workflow in production, often days after the code shipped.
        """

        # (1) DRAIN HANDLERS FIRST. If a signal/update handler were still
        # mid-execution when we continue-as-new, its work could be lost —
        # the SDK gives us exactly this wait_condition for that reason.
        # (In this demo, our handlers are already synchronous and thin, so
        # this resolves instantly — but the rule doesn't change based on
        # how fast your handlers happen to be; always wait for this.)
        await workflow.wait_condition(workflow.all_handlers_finished)
        self._state.log("all handlers drained — safe to continue-as-new")

        # (2) RECOMPUTE ANY REMAINING TIMER AS A FRESH DEADLINE, NOT A
        # DURATION. We already store next_scheduled_spawn_at as an ISO
        # datetime (see run()'s first-run branch and _maybe_fire_scheduled_spawn),
        # so it survives being handed to the next run completely intact —
        # this is the payoff of choosing a concrete-datetime representation
        # up front rather than "N days from when I started."
        if self._state.next_scheduled_spawn_at:
            self._state.log(f"carrying forward pending deadline: {self._state.next_scheduled_spawn_at}")

        # (3) PARENT CLOSE POLICY. This is set at CHILD-START time, not
        # here — every workflow.start_child_workflow(...) call above
        # already passed parent_close_policy=ParentClosePolicy.ABANDON.
        # That's what stops the imminent continue_as_new() call below from
        # cancelling every still-running child the instant this run closes.
        # (Included here as a comment, not code, because there's nothing
        # left to DO about it at this point — it had to be set earlier.)

        # (4) BUILD THE STATE TO CARRY FORWARD. Whatever isn't in this
        # object does not survive. We reset the per-run counter
        # (_batches_spawned_this_run lives on self, not in MainWorkflowState)
        # because it's a demo-only forcing function, not real business state.
        next_input = MainWorkflowInput(process_id=self._process_id, resume_state=self._state)

        self._state.log(
            f"continuing as new — {len(self._state.batches)} batch(es) tracked, "
            f"{self._state.active_child_count} child(ren) still active, will be abandoned-and-reattached"
        )

        # (5) ACTUALLY CONTINUE. In Python this call raises an internal
        # exception that stops the current run immediately — nothing
        # after this call in the enclosing function will execute.
        workflow.continue_as_new(args=[next_input])