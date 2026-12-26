"""Background task: reload the model file on an interval if it changed. Never raises."""
from __future__ import annotations

import asyncio
import logging

from ml.serve.model import LatencyModel

log = logging.getLogger("pgpilot.ml.reloader")


class ModelReloader:
    def __init__(self, model: LatencyModel, path: str, interval: float = 30.0):
        self.model = model
        self.path = path
        self.interval = interval
        self._task: asyncio.Task | None = None
        self._stopping = False

    async def start(self) -> None:
        self.model.load_if_changed(self.path)   # best-effort initial load; ok if it's not there yet
        self._task = asyncio.create_task(self._loop())

    async def stop(self) -> None:
        self._stopping = True
        if self._task is not None:
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)

    async def _loop(self) -> None:
        while not self._stopping:
            await asyncio.sleep(self.interval)
            try:
                if self.model.load_if_changed(self.path):
                    log.info("reloaded model from %s (%d training rows)", self.path, self.model.n_rows)
            except Exception as e:
                log.warning("model reload check failed: %r", e)