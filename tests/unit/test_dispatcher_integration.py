"""End-to-end dispatcher integration: real Huey engine + bare dispatcher."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

pytest.importorskip("huey")

from huey import MemoryHuey
from z4j_bare.buffer import BufferStore
from z4j_bare.dispatcher import CommandDispatcher
from z4j_core.transport.frames import CommandFrame, CommandPayload
from z4j_huey import HueyEngineAdapter


@pytest.fixture
def buf(tmp_path: Path) -> BufferStore:
    store = BufferStore(path=tmp_path / "buf.sqlite")
    yield store
    store.close()


@pytest.fixture
def huey():
    inst = MemoryHuey("dispatch-test", immediate=False)

    @inst.task()
    def send_email(to, *, template):
        return (to, template)

    return inst


def test_adapter_attests_safe_retry_contract_p1_1() -> None:
    # P1-1: the dispatcher refuses a huey retry unless the loaded adapter
    # attests it strips the smuggled control key and fails closed. This 1.7.1
    # adapter must set the flag; a pre-1.7.1 adapter lacks it.
    assert HueyEngineAdapter.safe_retry_by_reference is True


@pytest.mark.asyncio
async def test_schedule_fire_end_to_end_through_dispatcher(
    huey,
    buf: BufferStore,
) -> None:
    engine = HueyEngineAdapter(huey=huey)
    dispatcher = CommandDispatcher(
        engines={"huey": engine},
        schedulers={},
        buffer=buf,
    )

    name = next(k for k in huey._registry._registry if k.endswith(".send_email"))

    frame = CommandFrame(
        id="cmd_e2e_huey_01",
        payload=CommandPayload(
            action="schedule.fire",
            target={},
            parameters={
                "schedule_id": "s1",
                "schedule_name": "nightly-emails",
                "task_name": name,
                "engine": "huey",
                "args": ["alice@example.com"],
                "kwargs": {"template": "welcome"},
                "fire_id": "f1",
            },
        ),
        hmac="deadbeef" * 8,
    )

    await dispatcher.handle(frame)

    results = [e for e in buf.drain(10) if e.kind == "command_result"]
    parsed = json.loads(results[0].payload.decode("utf-8"))
    assert parsed["payload"]["status"] == "success", f"got {parsed['payload'].get('error')!r}"
    assert parsed["payload"]["result"]["engine"] == "huey"
    assert parsed["payload"]["result"]["task_id"] is not None
