"""
Bonus: Replayer in CI.

WHAT THIS IS: a standalone pytest-style test that takes a real, previously
recorded Workflow Execution history (downloaded as JSON) and replays it
against your CURRENT MainWorkflow code. If your code has changed in a way
that would produce a different sequence of decisions than what the history
recorded — a non-determinism error — this test fails loudly, in CI, before
the bad code ever reaches a worker serving real long-running workflows.

HOW TO GET A HISTORY FILE TO TEST AGAINST:
    temporal workflow show --workflow-id <id> --output json > history.json
(Or: open the workflow in the Temporal UI -> Recent Events -> Download.)

WHY THIS MATTERS ESPECIALLY FOR A LONG-LIVED ENTITY WORKFLOW:
A workflow like MainWorkflow is designed to live a long time and
Continue-As-New multiple times. Every one of those in-flight executions is
running code from whatever version was deployed when it started (or
continued). If you ship a change that replays incompatibly with what's
already recorded in an open workflow's history, that workflow breaks —
not at deploy time, but the next time it's given a new task, which could
be days later and much harder to debug. Catching this in CI, against real
saved histories from your own workflows, is the safety net this test
provides.

WIRING THIS INTO CI (not code, just the recipe):
    1. Periodically (e.g. nightly) pull a handful of open AND recently
       closed MainWorkflow histories via the CLI command above.
    2. Commit them to a `tests/histories/` folder (or store them wherever
       your CI can fetch them from).
    3. Run this test (or the pytest version of it) on every PR, before merge.
    4. When you intentionally change MainWorkflow's logic in a way that
       breaks compatibility, you'll need the Patching APIs (workflow.patched
       / workflow.deprecate_patch) — a deeper topic not covered in this
       demo, but the replay test above is what will TELL you that you need it.
"""

import asyncio
import json
import sys

from temporalio.client import WorkflowHistory
from temporalio.worker import Replayer

from child_workflows import (
    CohortMemberWorkflow,
    ConsultingChildWorkflow,
    StateReadingChildWorkflow,
)
from main_workflow import MainWorkflow


async def replay_history_file(history_path: str) -> None:
    with open(history_path, "r") as f:
        history_json = json.load(f)

    # workflow_id here is just a label for error messages — it does not
    # need to match the original workflow's real ID.
    history = WorkflowHistory.from_json("replayed-main-workflow", history_json)

    replayer = Replayer(
        workflows=[
            MainWorkflow,
            CohortMemberWorkflow,
            ConsultingChildWorkflow,
            StateReadingChildWorkflow,
        ]
    )

    # raise_on_replay_failure=True (the default) means a non-determinism
    # error raises immediately — exactly what you want in a CI gate.
    await replayer.replay_workflow(history)
    print(f"OK: {history_path} replayed cleanly against current workflow code.")


if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("Usage: python replay_test.py <path-to-history.json>")
        sys.exit(1)
    asyncio.run(replay_history_file(sys.argv[1]))