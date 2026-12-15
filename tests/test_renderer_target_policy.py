"""Offline regressions for attribution of browser-level CDP events."""

import asyncio
from types import SimpleNamespace

from parsingutil.renderer import ChromiumRenderer, _PageState


def test_unrelated_root_targets_never_receive_crawl_authority():
    async def run():
        renderer = ChromiumRenderer(SimpleNamespace(), SimpleNamespace())
        target = {"targetId": "browser-owned", "type": "worker", "browserContextId": "other"}
        event = {"method": "Target.attachedToTarget", "params": {
            "targetInfo": target, "sessionId": "unrelated", "waitingForDebugger": True,
        }}
        renderer._event(event)
        assert not renderer.broken
        state = renderer.state = _PageState("https://example.test/", "https://example.test/")
        state.context = "crawl"
        renderer._event(event)
        target = dict(target, targetId="new-browser-owned")
        renderer._event({"method": "Target.attachedToTarget", "params": {
            "targetInfo": target, "sessionId": "new-unrelated", "waitingForDebugger": True,
        }})
        renderer._event({"method": "Target.targetCrashed", "params": {"targetId": target["targetId"]}})
        assert not state.tasks
        assert not state.sessions
        assert not state.observations
        assert not state.abort.is_set()
    asyncio.run(run())


def test_related_unsupported_worker_is_not_resumed_and_is_counted():
    async def run():
        renderer = ChromiumRenderer(SimpleNamespace(), SimpleNamespace())
        state = renderer.state = _PageState("https://example.test/", "https://example.test/")
        state.context = "crawl"
        state.sessions.add("page-session")
        renderer._event({"method": "Target.attachedToTarget", "sessionId": "page-session",
                         "params": {"targetInfo": {"targetId": "worker", "type": "worker"},
                                    "sessionId": "worker-session", "waitingForDebugger": True}})
        await asyncio.gather(*state.tasks)
        assert "worker-session" not in state.sessions
        assert state.blocked == 1
        assert state.observations["Unsupported browser target blocked: worker"] == 1
    asyncio.run(run())
