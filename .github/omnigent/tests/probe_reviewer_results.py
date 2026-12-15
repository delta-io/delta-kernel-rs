"""Exercise the pinned runner's delayed inbox with synthetic child completions.

The workflow runs this probe with Omnigent installed and the reviewer bundle expanded.
Use the real policy engine and inbox. Supply synthetic final assistant messages and serve
session history from memory without starting a model.
"""

import asyncio
import json
import unittest
from pathlib import Path

import httpx
from omnigent.harness_aliases import is_native_harness
from omnigent.policies.function import resolve_function_policy
from omnigent.runner import subagent_work, tool_dispatch
from omnigent.runner.session_history import build_session_history
from omnigent.runtime.policies.engine import PolicyEngine
from omnigent.server.routes.sessions import _build_evaluation_context
from omnigent.spec import load
from omnigent.spec.types import Phase

CLEAN = '{"findings":[],"coverage_gaps":[]}'
PARENT = "conv_probe_parent"


class ResultDeliveryTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.reviewer = load(Path(".github/omnigent/reviewer"), expand_env=False)
        policies = self.reviewer.guardrails.policies
        names = [policy.name for policy in policies]
        self.assertEqual(names[-1], "append_child_task_body")
        self.assertIn("validate_reviewer_result", names[:-1])
        self.engine = PolicyEngine(
            policies=[resolve_function_policy(policy) for policy in policies],
            initial_labels={}, label_defs={}, ask_timeout=1,
            conversation_id=PARENT, conversation_store=None,
        )
        self.inbox = asyncio.Queue()
        subagent_work._session_inboxes_ref[PARENT] = self.inbox
        self.addCleanup(subagent_work._session_inboxes_ref.pop, PARENT)
        self.client = httpx.AsyncClient(
            transport=httpx.MockTransport(self.respond), base_url="https://probe.invalid"
        )
        self.addAsyncCleanup(self.client.aclose)
        self.messages = {}
        self.history = build_session_history(
            _background_tasks=set(), _last_server_item_id={}, _persist_cancellation_items=None,
            _session_histories=self.messages, _session_spec_cache={}, server_client=self.client,
        )
        self.attempt = 0
        self.transient_failure = False

    async def respond(self, request):
        if request.url.path.endswith("/policies/evaluate"):
            event = json.loads(request.content)["event"]
            self.assertEqual(event["type"], "PHASE_TOOL_RESULT")
            self.assertEqual(event["data"]["result"], self.output)
            ctx = _build_evaluation_context(Phase.TOOL_RESULT, event["data"], event)
            verdict = await self.engine.evaluate(ctx)
            if self.transient_failure:
                self.transient_failure = False
                return httpx.Response(200, json=[])
            return httpx.Response(200, json={
                "result": f"POLICY_ACTION_{verdict.action.name}",
                "reason": verdict.reason, "data": verdict.data,
            })
        if request.url.path.endswith("/items"):
            self.assertTrue(request.url.path.endswith(f"/{self.child}/items"))
            return httpx.Response(200, json={"data": self.messages[self.child]})
        # Child session metadata and delivery receipts need no persistent state.
        return httpx.Response(200, json={})

    async def deliver(self, role, output, status="completed"):
        self.attempt += 1
        self.child = f"conv_probe_{self.attempt}"
        self.output = output
        subagent_work.register_subagent_work(
            parent_session_id=PARENT, child_session_id=self.child, agent=role, title="probe",
        )
        if status == "completed":
            # Both configured harnesses use the runner's non-native turn completion path.
            harness = tool_dispatch._subagent_harness(role, self.reviewer)
            self.assertFalse(is_native_harness(harness))
            self.messages[self.child] = [{
                "type": "message", "role": "assistant",
                "content": [{"type": "output_text", "text": output}],
            }]
            output = self.history.extract_last_assistant_text(self.child)
        subagent_work.mark_subagent_work_terminal(self.child, status=status, output=output)
        return await self.drain()

    async def drain(self):
        return await tool_dispatch._drain_inbox(
            self.inbox, server_client=self.client, conversation_id=PARENT,
        )

    async def test_first_pass_validation_precedes_clipping(self):
        # GIVEN: The preview ends inside a JSON string on whitespace that the inbox trims.
        prefix = '{"findings":[],"coverage_gaps":["'
        output = prefix.ljust(12_000, " ") + 'missing evidence"]}'
        harnesses = set()
        for agent in self.reviewer.sub_agents:
            role = agent.name
            if role == "disprove-reviewer":
                continue
            harnesses.add(tool_dispatch._subagent_harness(role, self.reviewer))
            with self.subTest(role=role):
                # WHEN: The same preview belongs to a malformed result and a valid retry.
                denied = await self.deliver(role, output + "invalid")
                accepted = await self.deliver(role, output)

                # THEN: Suppression preserves task status. Only the accepted reply can be paged.
                self.assertIn("completed", denied)
                self.assertIn("Result suppressed by policy: invalid_result", denied)
                self.assertNotIn("sys_session_get_history", denied)
                self.assertIn(f"{prefix}\n...[truncated", accepted)
                self.assertIn(f"conversation_id={self.child}", accepted)
                pages = []
                for offset in (0, 12_000):
                    history = await tool_dispatch._session_get_history_via_rest({
                        "conversation_id": self.child, "tail_items": 1,
                        "content_max_chars": 12_000, "content_offset_chars": offset,
                    }, self.client)
                    text = json.loads(history)["items"][0]["text"]
                    pages.append(text.removesuffix(" [truncated]"))
                self.assertEqual("".join(pages), output)
        self.assertEqual(harnesses, {"claude-sdk", "codex"})

    async def test_task_status_and_redelivery_are_independent_of_format(self):
        # GIVEN: A failed assignment with valid JSON and a separate successful retry.
        failed = await self.deliver("docs-reviewer", CLEAN, "failed")
        self.assertIn("failed", failed)
        self.assertIn(CLEAN, failed)

        # WHEN: The policy response is lost after evaluating the retry.
        self.transient_failure = True
        self.assertNotIn(CLEAN, await self.deliver("docs-reviewer", CLEAN))
        self.assertEqual(self.inbox.qsize(), 1)

        # THEN: Omnigent redelivers the same attempt once. Checker verdicts pass unchanged.
        replay = await self.drain()
        self.assertIn(self.child, replay)
        self.assertEqual(replay.count(CLEAN), 1)
        self.assertTrue(self.inbox.empty())
        self.assertIn("CONFIRMED", await self.deliver("disprove-reviewer", "CONFIRMED"))


if __name__ == "__main__":
    unittest.main()
