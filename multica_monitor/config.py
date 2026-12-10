"""Strict JSON-storable configuration for Multica Monitor."""

from __future__ import annotations

from typing import Literal, Self
from urllib.parse import urlsplit

from pydantic import Field, field_validator, model_validator
from yuki_plugin_sdk.context import PluginContext
from yuki_plugin_sdk.models import StrictModel

DEFAULT_EVENT_TYPES: tuple[str, ...] = ("mentioned",)
SECRET_NAME = "MULTICA_TOKEN"


def _validate_http_origin(value: str, field_name: str) -> str:
    cleaned = value.strip().rstrip("/")
    parsed = urlsplit(cleaned)
    if parsed.scheme not in {"http", "https"} or not parsed.netloc:
        raise ValueError(f"{field_name} must be a valid http(s) URL")
    if parsed.username or parsed.password or parsed.query or parsed.fragment:
        raise ValueError(f"{field_name} must not include credentials, query, or fragment")
    return cleaned


class NotificationTargetConfig(StrictModel):
    target_type: Literal["group", "private"]
    target_id: str = Field(min_length=1, max_length=64)
    conversation_id: str | None = Field(default=None, max_length=64)
    ask_agent: bool = True
    send_text: bool = False

    @model_validator(mode="after")
    def require_delivery_channel(self) -> Self:
        if not self.ask_agent and not self.send_text:
            raise ValueError("at least one of ask_agent or send_text must be enabled")
        return self


class WorkspaceSubscription(StrictModel):
    workspace_id: str = Field(min_length=1, max_length=64)
    name: str = Field(default="", max_length=128)
    slug: str = Field(default="", max_length=128)
    enabled: bool = True
    event_types: tuple[str, ...] = DEFAULT_EVENT_TYPES
    ignored_actor_ids: tuple[str, ...] = ()
    include_read: bool = False
    targets: tuple[NotificationTargetConfig, ...] = ()

    @field_validator("workspace_id", "name", "slug")
    @classmethod
    def _strip(cls, value: str) -> str:
        return value.strip()

    @field_validator("event_types", "ignored_actor_ids")
    @classmethod
    def _dedupe_nonempty(cls, value: tuple[str, ...]) -> tuple[str, ...]:
        out: list[str] = []
        seen: set[str] = set()
        for raw in value:
            cleaned = raw.strip()
            if cleaned and cleaned not in seen:
                seen.add(cleaned)
                out.append(cleaned)
        return tuple(out)

    @model_validator(mode="after")
    def _unique_targets(self) -> Self:
        keys = [(t.target_type, t.target_id, t.conversation_id) for t in self.targets]
        if len(keys) != len(set(keys)):
            raise ValueError("workspace targets must be unique")
        return self

    def display_name(self) -> str:
        return self.name or self.slug or self.workspace_id


class MulticaMonitorConfig(StrictModel):
    server_url: str = Field(default="https://api.multica.ai", max_length=256)
    app_url: str = Field(default="https://multica.ai", max_length=256)
    poll_interval_seconds: int = Field(default=20, ge=5, le=3600)
    initial_sync_mode: Literal["baseline", "replay_recent"] = "baseline"
    replay_recent_limit: int = Field(default=3, ge=1, le=20)
    default_workspace_id: str = Field(default="", max_length=64)
    workspaces: tuple[WorkspaceSubscription, ...] = ()

    @field_validator("server_url")
    @classmethod
    def _valid_server_url(cls, value: str) -> str:
        return _validate_http_origin(value, "server_url")

    @field_validator("app_url")
    @classmethod
    def _valid_app_url(cls, value: str) -> str:
        return _validate_http_origin(value, "app_url")

    @field_validator("default_workspace_id")
    @classmethod
    def _strip_default_ws(cls, value: str) -> str:
        return value.strip()

    @model_validator(mode="after")
    def _unique_workspaces(self) -> Self:
        ids = [w.workspace_id.casefold() for w in self.workspaces]
        if len(ids) != len(set(ids)):
            raise ValueError("workspaces must be unique by workspace_id")
        return self

    def resolve_workspace(self, workspace_id: str | None = None) -> WorkspaceSubscription | None:
        requested = (workspace_id or "").strip()
        if requested:
            for item in self.workspaces:
                if item.workspace_id == requested or (
                    item.slug and item.slug.casefold() == requested.casefold()
                ):
                    return item
            return WorkspaceSubscription(workspace_id=requested)
        if self.default_workspace_id:
            for item in self.workspaces:
                if item.workspace_id == self.default_workspace_id:
                    return item
            return WorkspaceSubscription(workspace_id=self.default_workspace_id)
        if self.workspaces:
            return self.workspaces[0]
        return None


CONFIG_KEYS = tuple(MulticaMonitorConfig.model_fields)


async def load_config(context: PluginContext) -> MulticaMonitorConfig:
    values: dict[str, object] = {}
    for key in CONFIG_KEYS:
        value = await context.config.get(key)
        if value is not None:
            values[key] = value
    return MulticaMonitorConfig.model_validate(values)


async def save_workspaces(
    context: PluginContext,
    workspaces: tuple[WorkspaceSubscription, ...],
) -> None:
    await context.config.set(
        "workspaces",
        [item.model_dump(mode="json") for item in workspaces],
    )


def issue_web_url(app_url: str, workspace_slug: str, issue_ref: str) -> str:
    if not workspace_slug or not issue_ref:
        return ""
    return f"{app_url.rstrip('/')}/{workspace_slug}/issues/{issue_ref}"
