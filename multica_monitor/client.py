"""Thin async HTTP client for Multica REST API via Yuki Plugin Host HttpFacade."""

from __future__ import annotations

import json
import time
from dataclasses import dataclass
from typing import Any
from urllib.parse import quote

from yuki_plugin_sdk.context import PluginContext

from .config import SECRET_NAME

_DIRECTORY_TTL_SECONDS = 600.0


class MulticaApiError(RuntimeError):
    """Typed Multica API error carrying a non-sensitive diagnostic category."""

    def __init__(self, category: str, message: str, *, status_code: int | None = None) -> None:
        super().__init__(message)
        self.category = category
        self.status_code = status_code


@dataclass(slots=True)
class ActorDirectory:
    fetched_at: float
    members: dict[str, dict[str, Any]]
    agents: dict[str, dict[str, Any]]

    def format_actor(self, actor_type: str | None, actor_id: str | None) -> str:
        kind = (actor_type or "").strip()
        aid = (actor_id or "").strip()
        if not aid:
            return kind or "system"
        if kind == "member" and aid in self.members:
            name = str(self.members[aid].get("name") or "").strip()
            if name:
                return f"member:{name}"
        if kind == "agent" and aid in self.agents:
            name = str(self.agents[aid].get("name") or "").strip()
            if name:
                return f"agent:{name}"
        if kind:
            return f"{kind}:{aid}"
        return aid


class MulticaClient:
    """Uses `ctx.http` + `auth_secret="MULTICA_TOKEN"` exclusively."""

    def __init__(self, context: PluginContext) -> None:
        self._context = context
        self._directories: dict[str, ActorDirectory] = {}

    def _require_secret(self) -> None:
        if not self._context.secrets.configured(SECRET_NAME):
            raise MulticaApiError(
                "secret_missing",
                f"Plugin secret {SECRET_NAME} is not configured.",
            )

    async def _request_json(
        self,
        method: str,
        server_url: str,
        path: str,
        *,
        workspace_id: str,
        payload: dict[str, Any] | None = None,
        extra_headers: dict[str, str] | None = None,
    ) -> Any:
        self._require_secret()
        url = f"{server_url.rstrip('/')}{path}"
        headers: dict[str, str] = {
            "Accept": "application/json",
            "X-Workspace-ID": workspace_id,
        }
        body: bytes | None = None
        if payload is not None:
            headers["Content-Type"] = "application/json"
            body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        if extra_headers:
            headers.update(extra_headers)
        result = await self._context.http.request(
            method,
            url,
            headers=headers,
            body=body,
            auth_secret=SECRET_NAME,
        )
        data = result.data if isinstance(result.data, dict) else {}
        raw_status = data.get("status_code")
        status_code: int | None = raw_status if isinstance(raw_status, int) else None
        raw_body_val = data.get("body")
        raw_body: str = raw_body_val if isinstance(raw_body_val, str) else ""
        if not result.ok:
            category = (
                f"multica_http_{status_code}"
                if status_code is not None
                else (result.error_code or "http_request_failed").replace(".", "_")
            )
            detail = _extract_error_message(raw_body) or result.detail or "Multica request failed"
            raise MulticaApiError(category, detail, status_code=status_code)
        if not raw_body.strip():
            return {}
        try:
            return json.loads(raw_body)
        except json.JSONDecodeError as exc:
            raise MulticaApiError("invalid_json_response", "Multica returned invalid JSON") from exc

    async def list_inbox(self, server_url: str, workspace_id: str) -> list[dict[str, Any]]:
        data = await self._request_json("GET", server_url, "/api/inbox", workspace_id=workspace_id)
        if isinstance(data, list):
            return [item for item in data if isinstance(item, dict)]
        raise MulticaApiError("invalid_inbox_shape", "Unexpected /api/inbox response shape")

    async def mark_inbox_read(
        self, server_url: str, workspace_id: str, inbox_item_id: str
    ) -> dict[str, Any]:
        encoded = quote(inbox_item_id.strip(), safe="")
        data = await self._request_json(
            "POST", server_url, f"/api/inbox/{encoded}/read", workspace_id=workspace_id
        )
        return data if isinstance(data, dict) else {}

    async def mark_issue_inbox_read(
        self, server_url: str, workspace_id: str, issue_ref: str
    ) -> dict[str, Any]:
        encoded = quote(issue_ref.strip(), safe="")
        data = await self._request_json(
            "POST", server_url, f"/api/inbox/issues/{encoded}/read", workspace_id=workspace_id
        )
        return data if isinstance(data, dict) else {}

    async def get_issue(self, server_url: str, workspace_id: str, issue_ref: str) -> dict[str, Any]:
        encoded = quote(issue_ref.strip(), safe="")
        data = await self._request_json(
            "GET", server_url, f"/api/issues/{encoded}", workspace_id=workspace_id
        )
        if isinstance(data, dict):
            return data
        raise MulticaApiError("invalid_issue_shape", "Unexpected issue response shape")

    async def list_comments(
        self, server_url: str, workspace_id: str, issue_ref: str
    ) -> list[dict[str, Any]]:
        encoded = quote(issue_ref.strip(), safe="")
        data = await self._request_json(
            "GET", server_url, f"/api/issues/{encoded}/comments", workspace_id=workspace_id
        )
        if isinstance(data, list):
            return [item for item in data if isinstance(item, dict)]
        raise MulticaApiError("invalid_comments_shape", "Unexpected comments response shape")

    async def add_comment(
        self,
        server_url: str,
        workspace_id: str,
        issue_ref: str,
        *,
        content: str,
        parent_id: str | None = None,
        steer: bool = False,
        idempotency_key: str | None = None,
    ) -> dict[str, Any]:
        encoded = quote(issue_ref.strip(), safe="")
        payload: dict[str, Any] = {"content": content}
        if parent_id is not None and parent_id.strip():
            payload["parent_id"] = parent_id.strip()
        if steer:
            payload["steer"] = True
        extra: dict[str, str] = {}
        if idempotency_key is not None and idempotency_key.strip():
            extra["Idempotency-Key"] = idempotency_key.strip()
        data = await self._request_json(
            "POST",
            server_url,
            f"/api/issues/{encoded}/comments",
            workspace_id=workspace_id,
            payload=payload,
            extra_headers=extra or None,
        )
        if isinstance(data, dict):
            return data
        raise MulticaApiError("invalid_comment_shape", "Unexpected comment response shape")

    async def list_members(self, server_url: str, workspace_id: str) -> list[dict[str, Any]]:
        encoded = quote(workspace_id.strip(), safe="")
        data = await self._request_json(
            "GET", server_url, f"/api/workspaces/{encoded}/members", workspace_id=workspace_id
        )
        if isinstance(data, list):
            return [item for item in data if isinstance(item, dict)]
        return []

    async def list_agents(self, server_url: str, workspace_id: str) -> list[dict[str, Any]]:
        data = await self._request_json("GET", server_url, "/api/agents", workspace_id=workspace_id)
        if isinstance(data, list):
            return [item for item in data if isinstance(item, dict)]
        return []

    async def get_directory(
        self, server_url: str, workspace_id: str, *, force_refresh: bool = False
    ) -> ActorDirectory:
        now = time.monotonic()
        cached = self._directories.get(workspace_id)
        if (
            not force_refresh
            and cached is not None
            and (now - cached.fetched_at) < _DIRECTORY_TTL_SECONDS
        ):
            return cached
        members_list = await self.list_members(server_url, workspace_id)
        agents_list = await self.list_agents(server_url, workspace_id)
        members: dict[str, dict[str, Any]] = {}
        for row in members_list:
            uid = str(row.get("user_id") or row.get("id") or "").strip()
            if uid:
                members[uid] = row
        agents: dict[str, dict[str, Any]] = {}
        for row in agents_list:
            aid = str(row.get("id") or "").strip()
            if aid:
                agents[aid] = row
        directory = ActorDirectory(fetched_at=now, members=members, agents=agents)
        self._directories[workspace_id] = directory
        return directory


def _extract_error_message(raw_body: str) -> str:
    if not raw_body:
        return ""
    try:
        parsed = json.loads(raw_body)
    except json.JSONDecodeError:
        return raw_body[:200]
    if isinstance(parsed, dict):
        for key in ("error", "message", "detail"):
            val = parsed.get(key)
            if isinstance(val, str) and val.strip():
                return val.strip()[:200]
    return raw_body[:200]
