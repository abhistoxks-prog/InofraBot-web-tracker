"""Deterministic Manager Agent package (planner & non-destructive auditor)."""

from core.manager.auditor import (
    MANAGER_STATUS_CACHE_KEY,
    DailyDigestReport,
    IncidentSeverity,
    ManagerAuditSnapshot,
    ManagerIncident,
    SystemAuditor,
)
from core.manager.planner import TrackingModeOverride, TrackingPlan, TrackingStrategy, plan_tracking

__all__ = [
    "DailyDigestReport",
    "IncidentSeverity",
    "MANAGER_STATUS_CACHE_KEY",
    "ManagerAuditSnapshot",
    "ManagerIncident",
    "SystemAuditor",
    "TrackingModeOverride",
    "TrackingPlan",
    "TrackingStrategy",
    "plan_tracking",
]
