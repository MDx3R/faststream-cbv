"""Shared domain-neutral models and fake handlers for router integration tests."""

from __future__ import annotations

from pydantic import BaseModel


class Event(BaseModel):
    item_id: int
    action: str


class ResultEvent(BaseModel):
    item_id: int
    handled_by: str


class RecordingHandler:
    def __init__(self) -> None:
        self.received: list[Event] = []

    async def handle(self, event: Event) -> None:
        self.received.append(event)
