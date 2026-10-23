"""Typed, read-only Contract decisions for an active Thread."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


CAN_QUERY = """
query Can($threadId: ID!, $action: String, $goal: String, $context: JSON) {
  can(threadId: $threadId, action: $action, goal: $goal, context: $context) {
    threadId stepName allowed status matchedBy requiredSteps
    satisfiedSteps missingSteps previousStep reason
  }
}
"""
SHOULD_QUERY = """
query Should($threadId: ID!, $action: String, $goal: String) {
  should(threadId: $threadId, action: $action, goal: $goal) {
    threadId stepName eligible recommendation reason
  }
}
"""
NEXT_QUERY = """
query Next($threadId: ID!) {
  next(threadId: $threadId) { threadId paths { actions status reason } }
}
"""


def candidate_variables(action: str | None, goal: str | None) -> dict[str, str | None]:
    if (action is not None and not isinstance(action, str)) or (
        goal is not None and not isinstance(goal, str)
    ):
        raise TypeError("action and goal must be strings")
    action = action.strip() if action else None
    goal = goal.strip() if goal else None
    if bool(action) == bool(goal):
        raise ValueError("provide exactly one non-empty action or goal")
    if goal and len(goal) > 4096:
        raise ValueError("goal must be at most 4096 characters")
    return {"action": action, "goal": goal}


@dataclass(frozen=True)
class CanDecision:
    thread_id: str
    step_name: str
    allowed: bool
    status: str
    matched_by: str
    required_steps: list[str]
    satisfied_steps: list[str]
    missing_steps: list[str]
    previous_step: str | None
    reason: str

    @classmethod
    def from_payload(cls, data: dict[str, Any]) -> CanDecision:
        return cls(
            data["threadId"], data["stepName"], data["allowed"], data["status"],
            data["matchedBy"], data["requiredSteps"], data["satisfiedSteps"],
            data["missingSteps"], data.get("previousStep"), data["reason"],
        )


@dataclass(frozen=True)
class ShouldDecision:
    thread_id: str
    step_name: str
    eligible: bool
    recommendation: str
    reason: str

    @classmethod
    def from_payload(cls, data: dict[str, Any]) -> ShouldDecision:
        return cls(
            data["threadId"], data["stepName"], data["eligible"],
            data["recommendation"], data["reason"],
        )


@dataclass(frozen=True)
class NextPath:
    actions: list[str]
    status: str
    reason: str


@dataclass(frozen=True)
class NextDecision:
    thread_id: str
    paths: list[NextPath]

    @classmethod
    def from_payload(cls, data: dict[str, Any]) -> NextDecision:
        return cls(
            data["threadId"],
            [NextPath(path["actions"], path["status"], path["reason"]) for path in data["paths"]],
        )
