"""Plug-and-play Python SDK for Inofra Web-Tracker."""

from sdk.python.client import InofraWebTrackerClient, verify_webhook_signature

__all__ = ["InofraWebTrackerClient", "verify_webhook_signature"]
