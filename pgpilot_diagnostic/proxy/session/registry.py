"""Maps the fake (pid, secret) we hand to clients onto the session's CURRENT backend."""
from __future__ import annotations

import secrets
from typing import Protocol

from proxy.pool.backend import BackendConn


class Holder(Protocol):
    backend: BackendConn | None   # whichever backend the session has leased right now


class SessionRegistry:
    def __init__(self) -> None:
        self._next_pid = 1
        self._sessions: dict[tuple[int, int], Holder] = {}

    def register(self, holder: Holder) -> tuple[int, int]:
        key = (self._next_pid, secrets.randbits(31))
        self._next_pid += 1
        self._sessions[key] = holder
        return key

    def unregister(self, key: tuple[int, int]) -> None:
        self._sessions.pop(key, None)

    async def cancel(self, pid: int, secret: int) -> bool:
        holder = self._sessions.get((pid, secret))
        backend = holder.backend if holder else None
        if backend is None:           # session is between queries: nothing to cancel
            return False
        await backend.cancel()
        return True

    def __len__(self) -> int:
        return len(self._sessions)