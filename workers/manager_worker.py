"""Background Manager Agent worker running periodic non-destructive audits."""

from __future__ import annotations

import asyncio
from contextlib import suppress

from core.manager.auditor import SystemAuditor
from core.ports.queue import QueuePort
from core.ports.storage import StoragePort
from core.telemetry import get_logger

logger = get_logger(__name__)


class ManagerWorker:
    """Periodically runs deterministic non-destructive audits across workers and queues."""

    def __init__(
        self,
        *,
        storage: StoragePort,
        queue: QueuePort,
        audit_interval_sec: float = 30.0,
    ) -> None:
        self._auditor = SystemAuditor(storage=storage, queue=queue)
        self._audit_interval_sec = max(5.0, audit_interval_sec)

    async def run_once(self) -> int:
        snapshot = await self._auditor.run_audit(auto_heal=True)
        if not snapshot.healthy:
            logger.warning(
                "manager_audit_incidents_detected",
                incidents=len(snapshot.incidents),
                auto_actions=len(snapshot.auto_actions),
                workers_alive=snapshot.workers_alive,
            )
        return len(snapshot.incidents)

    async def run_forever(self, stop_event: asyncio.Event | None = None) -> None:
        stop = stop_event or asyncio.Event()
        while not stop.is_set():
            try:
                await self.run_once()
            except Exception as exc:  # noqa: BLE001
                logger.warning("manager_audit_error", error=str(exc))
            with suppress(TimeoutError):
                await asyncio.wait_for(stop.wait(), timeout=self._audit_interval_sec)
