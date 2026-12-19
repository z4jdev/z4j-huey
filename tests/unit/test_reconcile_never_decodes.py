"""Reconciliation never decodes a stored Huey result in the agent.

A result written with the instance's own serializer, plain or signed,
carries a value that records whether it was ever decoded. The probe must
answer without it running.
"""

from __future__ import annotations

from typing import Any

import pytest

pytest.importorskip("huey")

from huey import MemoryHuey
from huey.serializer import SignedSerializer
from z4j_huey import HueyEngineAdapter

DECODED: list[str] = []


def _record_decode(label: str) -> str:
    DECODED.append(label)
    return label


class _Planted:
    def __init__(self, label: str) -> None:
        self.label = label

    def __reduce__(self) -> tuple[Any, tuple[str]]:
        return (_record_decode, (self.label,))


@pytest.fixture(autouse=True)
def _clear_decoded() -> None:
    DECODED.clear()


@pytest.mark.parametrize(
    "huey",
    [
        MemoryHuey("plain", immediate=False),
        MemoryHuey("signed", immediate=False, serializer=SignedSerializer(secret="s3")),
        MemoryHuey("compressed", immediate=False, compression=True),
    ],
    ids=["plain", "signed", "compressed"],
)
@pytest.mark.asyncio
async def test_a_stored_result_is_never_decoded(huey: MemoryHuey) -> None:
    huey.storage.put_data("t-1", huey.serializer.serialize(_Planted(huey.name)))
    assert huey.storage.has_data_for_key("t-1")

    outcome = await HueyEngineAdapter(huey=huey).reconcile_task("t-1")

    assert outcome.status == "success"
    assert outcome.result == {
        "task_id": "t-1",
        "engine_state": "unknown",
        "finished_at": None,
        "exception": None,
    }
    assert DECODED == []
    assert huey.storage.has_data_for_key("t-1")
