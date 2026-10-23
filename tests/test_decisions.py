import asyncio

import pytest

from threadify.decisions import CanDecision, NextDecision, ShouldDecision
from threadify.thread import ThreadInstance


class DecisionClient:
    def __init__(self):
        self.calls = []

    async def query(self, query, variables):
        self.calls.append((query, variables))
        if "query Can" in query:
            return {"can": {
                "threadId": "thread-1", "stepName": "issue_refund", "allowed": True,
                "status": "allowed", "matchedBy": "classifier", "requiredSteps": [],
                "satisfiedSteps": [], "missingSteps": [], "previousStep": None,
                "reason": "eligible",
            }}
        if "query Should" in query:
            return {"should": {
                "threadId": "thread-1", "stepName": "issue_refund",
                "eligible": True, "recommendation": "uncertain", "reason": "unclear",
            }}
        return {"next": {
            "threadId": "thread-1", "paths": [
                {"actions": ["issue_refund"], "status": "allowed", "reason": "eligible"}
            ],
        }}


def test_thread_decisions_use_authenticated_graphql_client():
    asyncio.run(_exercise_decisions())


async def _exercise_decisions():
    client = DecisionClient()
    retriever = type("Retriever", (), {"_client": client})()
    connection = type("Connection", (), {"_get_data_retriever": lambda self: retriever})()
    thread = ThreadInstance(connection, "thread-1")

    can = await thread.can(goal="I want to process a refund", context={"amount": 12})
    should = await thread.should(action="issue_refund")
    next_decision = await thread.next()

    assert isinstance(can, CanDecision) and can.matched_by == "classifier"
    assert isinstance(should, ShouldDecision) and should.recommendation == "uncertain"
    assert isinstance(next_decision, NextDecision)
    assert next_decision.paths[0].actions == ["issue_refund"]
    assert [variables["threadId"] for _, variables in client.calls] == ["thread-1"] * 3
    assert client.calls[0][1]["context"] == {"amount": 12}
    assert client.calls[1][1]["action"] == "issue_refund"
    with pytest.raises(ValueError, match="exactly one"):
        await thread.can(action="issue_refund", goal="refund")
