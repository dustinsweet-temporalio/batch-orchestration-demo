"""
Shared types for the long-running batch orchestration demo.

Everything in this file is plain data (dataclasses) — no Temporal-specific
code lives here. Keeping workflow inputs/outputs as simple, serializable
dataclasses is what lets us pass this state through Continue-As-New later
without any surprises: whatever you can construct from these classes,
you can carry forward across a CAN boundary.
"""

from dataclasses import dataclass, field
from typing import Optional


class ChildOutcome:
    """
    The three outcomes a batch-member child workflow can signal back to
    Main. This is the payload Main's "first-to-react" branching logic
    reads — the decision Main makes is NOT simply "whoever finishes first
    wins"; it depends on WHAT that child reports.

    DELIBERATELY plain string constants on a plain class, NOT an Enum of
    any kind. Two different Enum shapes were tried here and each failed
    in a different, non-obvious way:

      - (str, Enum): a member of this type IS a str at the Python level.
        On the way OUT, json.dumps handles it fine (since it's already a
        str). But on the way BACK IN, when the data converter reconstructs
        a ChildOutcome from the field's type hint, something in that dual
        "I'm a string AND a special enum-typed field" nature causes the
        converter to treat the incoming string as an iterable to spread
        across the enum constructor, rather than a single value to look
        up — producing a member whose .value is a list of individual
        characters ("needs_retry" becomes ['n','e','e','d','s',...]).

      - Plain Enum: fixes the above, because a plain Enum member is never
        confusable with a str or sequence during decode. But a plain Enum
        member is ALSO not natively JSON-serializable at all — json.dumps
        has no idea how to encode it, and raises TypeError immediately on
        the way OUT, before decode is ever reached.

    Neither Enum shape round-trips both directions cleanly through
    Temporal's default JSON data converter. The fix that sidesteps BOTH
    failure modes: don't put an Enum in the dataclass field's type at
    all. ChildResult.outcome below is typed as plain `str`. These class
    attributes exist purely as named, typo-proof constants for use at
    every comparison and construction site — always compare and assign
    with ChildOutcome.SUCCESS etc., never a bare literal string — but the
    VALUE that actually flows through serialization is always a plain
    str, which has exactly one obvious, unambiguous JSON representation
    in both directions.
    """

    SUCCESS = "success"  # item processed cleanly — move forward with the next batch
    NEEDS_RETRY = "needs_retry"  # transient issue — try again with a fresh batch
    INVALID = "invalid"  # item itself is bad — no point retrying, escalate instead


@dataclass
class ChildResult:
    """
    What a batch-member child workflow reports back to Main.

    `outcome` is typed as plain `str` on purpose — see ChildOutcome's
    docstring above for why. Always assign and compare using the
    ChildOutcome.* constants (e.g. `outcome=ChildOutcome.SUCCESS`,
    `if result.outcome == ChildOutcome.SUCCESS:`), never a bare string
    literal, so a typo is still caught by "no such attribute" rather than
    silently comparing against the wrong string.
    """

    child_id: str
    batch_id: str
    outcome: str
    detail: str = ""


@dataclass
class ConsultRequest:
    """
    What a child sends to Main when it needs Main to make a call before the
    child can continue. Models a common real shape: "something went wrong
    mid-run — can I retry, or should I stop?"
    """

    child_id: str
    problem: str
    is_recoverable_guess: bool  # the child's own best guess, for Main to weigh


@dataclass
class ConsultReply:
    """Main's decision, signaled back to the waiting child."""

    should_retry: bool
    reason: str


@dataclass
class BatchRecord:
    """
    Main's bookkeeping for a single batch of children.

    A "batch" here is a real, named concept, not just a bare counter —
    it has membership, a gating flag, and a completion record. This
    matters any time a batch corresponds to a meaningful unit on the
    business side (a cohort, a wave, a shard of work) whose identity and
    strategy might differ from the batch before it.
    """

    batch_id: str
    child_ids: list[str]
    gated: bool = False  # has a "first-to-react" decision already fired for this batch?
    completed_child_ids: list[str] = field(default_factory=list)


@dataclass
class MainWorkflowState:
    """
    Everything Main needs to remember across a Continue-As-New boundary.

    This is the single most important dataclass in the whole demo: it is
    both (a) Main's live in-memory state during a run, and (b) the exact
    payload that gets handed to the next run when Main continues-as-new.
    If a field isn't in here, it does NOT survive a CAN — that's the rule,
    and it's why we're deliberate about what goes in this class.
    """

    batches: dict[str, BatchRecord] = field(default_factory=dict)
    active_child_count: int = 0

    # Timer state: a *duration* (e.g. "wait 45 days") is meaningless after
    # a Continue-As-New — what survives is a concrete deadline. We store
    # deadlines as ISO datetime strings (JSON-serializable) and recompute
    # "how long until then" fresh in every run.
    next_scheduled_spawn_at: Optional[str] = None  # ISO datetime, or None if none pending

    # A small append-only log so the demo's console output can narrate what
    # happened across CAN boundaries. Not required for correctness — purely
    # for legibility when you run this end to end.
    history_log: list[str] = field(default_factory=list)

    def log(self, message: str) -> None:
        self.history_log.append(message)


@dataclass
class MainWorkflowInput:
    """
    Input to MainWorkflow.run — used both for the very first run AND for
    every subsequent Continue-As-New run. `resume_state` is None only on
    the very first run; every CAN thereafter passes the carried-forward
    MainWorkflowState here.
    """

    process_id: str  # the business identifier for this whole long-running process
    resume_state: Optional[MainWorkflowState] = None


@dataclass
class HeartbeatCheckpoint:
    """
    The payload we heartbeat from a long-running activity. A heartbeat
    isn't just a liveness beacon — this payload is what lets a retried
    attempt resume from where the last attempt left off instead of
    redoing finished work.
    """

    steps_completed: int
    last_step_name: str