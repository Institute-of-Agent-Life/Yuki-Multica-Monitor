"""Read-only observation projection for Multica Monitor."""

from __future__ import annotations

from pydantic import ValidationError
from yuki_plugin_sdk.models import JsonValue
from yuki_plugin_sdk.observation import (
    JsonObject,
    PluginObservationContext,
    PluginObservationRequest,
)

from .config import CONFIG_KEYS, MulticaMonitorConfig
from .polling import DIAGNOSTICS_NAMESPACE, STATE_NAMESPACE, WorkspaceState


async def observe_workspaces(
    context: PluginObservationContext, request: PluginObservationRequest
) -> JsonObject:
    values: dict[str, object] = {}
    for key in CONFIG_KEYS:
        value = await context.get_config(key)
        if value is not None:
            values[key] = value
    config = MulticaMonitorConfig.model_validate(values)
    workspaces = sorted(config.workspaces, key=lambda item: item.workspace_id.casefold())
    if request.cursor is not None and request.cursor not in {
        item.workspace_id.casefold() for item in workspaces
    }:
        raise ValueError("observation cursor no longer configured")
    filtered = [
        item
        for item in workspaces
        if request.cursor is None or item.workspace_id.casefold() > request.cursor
    ]
    selected = filtered[: request.limit]
    rows: list[JsonValue] = []
    for sub in selected:
        raw = await context.get_state(STATE_NAMESPACE, sub.workspace_id)
        row: JsonObject = {
            "workspace_id": sub.workspace_id,
            "name": sub.display_name(),
            "slug": sub.slug,
            "enabled": sub.enabled,
            "event_types": list(sub.event_types),
            "target_count": len(sub.targets),
            "state_available": raw is not None,
        }
        diag = await context.get_state(DIAGNOSTICS_NAMESPACE, sub.workspace_id)
        if isinstance(diag, dict):
            cat = diag.get("category")
            if isinstance(cat, str) and len(cat) <= 64:
                row["error_category"] = cat
        if raw is not None:
            try:
                state = WorkspaceState.model_validate(raw)
                row.update(
                    {
                        "initialized": state.initialized,
                        "last_poll_at": state.last_poll_at.isoformat()
                        if state.last_poll_at
                        else None,
                        "last_success_at": (
                            state.last_success_at.isoformat() if state.last_success_at else None
                        ),
                        "consecutive_failures": state.consecutive_failures,
                        "accepted": state.accepted,
                        "filtered": state.filtered,
                        "pending_count": len(state.pending),
                        "seen_window": len(state.seen),
                    }
                )
            except ValidationError:
                row["state_error"] = "invalid_workspace_state"
        rows.append(row)
    return {
        "workspaces": rows,
        "next_cursor": selected[-1].workspace_id.casefold()
        if len(filtered) > request.limit
        else None,
        "config": {
            "server_url": config.server_url,
            "poll_interval_seconds": config.poll_interval_seconds,
            "initial_sync_mode": config.initial_sync_mode,
            "default_workspace_id": config.default_workspace_id,
        },
    }
