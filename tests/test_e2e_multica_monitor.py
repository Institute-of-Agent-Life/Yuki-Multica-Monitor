"""End-to-end verification suite for Yuki Multica Monitor (Plugin API 9.0).

Explicitly enumerates failure cases and exercises the full plugin lifecycle:
1. Plugin manifest + Host contract verification (`run_plugin_contract_tests`)
2. Command setup (`multica add / workspaces / types / pause / resume / status / test / remove`)
3. Baseline initial sync (existing unread mentions must NOT spam) vs `replay_recent`
4. Event filtering (`mentioned` vs `new_comment`, read/archived, `ignored_actor_ids`)
5. Summary formatting & 1200-char Host wakeup budget + mention readability
6. Crash recovery & idempotency (mid-batch `publish` failure replays exact `event_key`)
7. Auth / upstream HTTP failures (missing `MULTICA_TOKEN`, 500 recovery, `auth_secret`)
8. Superuser Agent tools end-to-end (inbox, issue, comments, add_comment with parent_id/steer/
   Idempotency-Key, mark_inbox_read, list_people, and invalid-input rejections)
9. Read-only `observe()` projection & invalid cursor rejection
10. Reproducible JSON artifact emission at `artifacts/e2e-verification-artifact.json`
11. Times: inbox, issue, comment list, new comment and `multica status` show UTC, so a reader
    who tells the user the time is eight hours off, and off by a day after 16:00 UTC
"""

from __future__ import annotations

import json
import shutil
from collections.abc import Mapping
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit
from uuid import uuid4

import pytest
from yuki_plugin_sdk.models import (
    BackgroundTargetGrantView,
    NotificationPublishReceipt,
    NotificationTarget,
    PublishNotificationRequest,
)
from yuki_plugin_sdk.observation import PluginObservationRequest
from yuki_plugin_sdk.registrar import (
    BackgroundServiceRegistration,
    CommandRegistration,
    ToolRegistration,
)
from yuki_plugin_sdk.results import PluginResult
from yuki_plugin_sdk.testing import FakePluginContext
from yuki_plugin_sdk.testing.contract import run_plugin_contract_tests
from yuki_plugin_sdk.testing.fake_services import FakeSecretsFacade

PLUGIN_ROOT = Path(__file__).resolve().parent.parent
ARTIFACT_PATH = PLUGIN_ROOT / "artifacts" / "e2e-verification-artifact.json"

WS_ID = "11111111-1111-1111-1111-111111111111"
WS_SLUG = "demo-team"
PERSON_ID = "22222222-2222-2222-2222-222222222222"
CONV_ID = "33333333-3333-3333-3333-333333333333"
ISSUE_ID = "44444444-4444-4444-4444-444444444444"
COMMENT_ID_1 = "55555555-5555-5555-5555-555555555551"
COMMENT_ID_2 = "55555555-5555-5555-5555-555555555552"
MEMBER_ID_ALICE = "66666666-6666-6666-6666-666666666661"
MEMBER_ID_ME = "66666666-6666-6666-6666-666666666662"
AGENT_ID_BOT = "77777777-7777-7777-7777-777777777771"


class _CapturingRegistrar:
    def __init__(self) -> None:
        self.tools: dict[str, ToolRegistration] = {}
        self.commands: dict[str, CommandRegistration] = {}
        self.background_services: dict[str, BackgroundServiceRegistration] = {}
        self.config_schema: type[Any] | None = None

    def register_tool(self, registration: ToolRegistration) -> None:
        self.tools[registration.metadata.name] = registration

    def register_command(self, registration: CommandRegistration) -> None:
        self.commands[registration.metadata.name] = registration

    def register_event_hook(self, registration: Any) -> None:
        raise AssertionError("unexpected event hook registration")

    def register_prompt_fragment(self, fragment: Any) -> None:
        raise AssertionError("unexpected prompt fragment registration")

    def register_admission_signal(self, registration: Any) -> None:
        raise AssertionError("unexpected admission signal registration")

    def register_config_schema(self, schema: type[Any]) -> None:
        self.config_schema = schema

    def register_background_service(self, registration: BackgroundServiceRegistration) -> None:
        self.background_services[registration.metadata.name] = registration


class _FakeObservationContext:
    def __init__(self, context: FakePluginContext) -> None:
        self._context = context

    async def get_config(self, key: str) -> Any:
        return await self._context.config.get(key)

    async def get_state(self, namespace: str, key: str) -> Any:
        return await self._context.storage.get(namespace, key)


class _MockMulticaServer:
    """In-memory Multica REST API obeying real endpoint routes & headers."""

    def __init__(self) -> None:
        self.requests: list[dict[str, Any]] = []
        self.fail_next_inbox_status: int | None = None
        self.inbox: list[dict[str, Any]] = []
        self.members: list[dict[str, Any]] = [
            {
                "id": "m-1",
                "user_id": MEMBER_ID_ALICE,
                "name": "Alice",
                "email": "alice@example.com",
                "role": "member",
                "workspace_id": WS_ID,
            },
            {
                "id": "m-2",
                "user_id": MEMBER_ID_ME,
                "name": "Owner",
                "email": "owner@example.com",
                "role": "owner",
                "workspace_id": WS_ID,
            },
        ]
        self.agents: list[dict[str, Any]] = [
            {
                "id": AGENT_ID_BOT,
                "name": "worker_agent",
                "status": "idle",
                "workspace_id": WS_ID,
                "archived_at": None,
            }
        ]
        self.issues: dict[str, dict[str, Any]] = {
            ISSUE_ID: {
                "id": ISSUE_ID,
                "identifier": "PRJ-42",
                "title": "Deployment rollout approval",
                "description": "Need confirmation before switching traffic.",
                "status": "in_review",
                "priority": "high",
                "assignee_type": "member",
                "assignee_id": MEMBER_ID_ME,
                "labels": [{"id": "lbl-1", "name": "needs-human"}],
                "workspace_id": WS_ID,
                "created_at": "2026-12-10T10:00:00Z",
                "updated_at": "2026-12-10T12:00:00Z",
            }
        }
        self.comments: dict[str, list[dict[str, Any]]] = {
            ISSUE_ID: [
                {
                    "id": COMMENT_ID_1,
                    "issue_id": ISSUE_ID,
                    "author_type": "agent",
                    "author_id": AGENT_ID_BOT,
                    "content": (
                        f"[@Owner](mention://member/{MEMBER_ID_ME}) "
                        "Dry run succeeded. Please confirm whether to run cutover."
                    ),
                    "type": "comment",
                    "parent_id": None,
                    "created_at": "2026-12-10T11:55:00Z",
                    "updated_at": "2026-12-10T11:55:00Z",
                    "resolved_at": None,
                    "pinned_at": None,
                }
            ]
        }
        self.idempotency_store: dict[str, dict[str, Any]] = {}

    def _resolve_issue_id(self, ref: str) -> str | None:
        if ref in self.issues:
            return ref
        for iid, issue in self.issues.items():
            if issue["identifier"].casefold() == ref.casefold():
                return iid
        return None

    async def request(
        self,
        method: str,
        url: str,
        *,
        headers: Mapping[str, str] | None = None,
        body: bytes | None = None,
        auth_secret: str | None = None,
    ) -> PluginResult:
        headers_dict = dict(headers or {})
        self.requests.append(
            {
                "method": method,
                "url": url,
                "headers": headers_dict,
                "body": body.decode("utf-8") if body else None,
                "auth_secret": auth_secret,
            }
        )
        # Host contract: Authorization must come via auth_secret, never raw header.
        assert "authorization" not in {k.casefold() for k in headers_dict}
        assert auth_secret == "MULTICA_TOKEN"

        parsed = urlsplit(url)
        path = parsed.path
        ws_header = headers_dict.get("X-Workspace-ID")

        if method == "GET" and path == "/api/inbox":
            if self.fail_next_inbox_status is not None:
                code = self.fail_next_inbox_status
                self.fail_next_inbox_status = None
                return PluginResult(
                    ok=False,
                    data={"status_code": code, "body": json.dumps({"error": "upstream error"})},
                    error_code="http.upstream_error",
                    detail="upstream returned a non-success status",
                )
            assert ws_header == WS_ID
            return _ok(self.inbox)

        if method == "GET" and path == f"/api/workspaces/{WS_ID}/members":
            return _ok(self.members)

        if method == "GET" and path == "/api/agents":
            assert ws_header == WS_ID
            return _ok(self.agents)

        if method == "GET" and path.startswith("/api/issues/") and path.endswith("/comments"):
            ref = path[len("/api/issues/") : -len("/comments")]
            iid = self._resolve_issue_id(ref)
            if iid is None:
                return _err(404, "issue not found")
            return _ok(self.comments.get(iid, []))

        if method == "POST" and path.startswith("/api/issues/") and path.endswith("/comments"):
            ref = path[len("/api/issues/") : -len("/comments")]
            iid = self._resolve_issue_id(ref)
            if iid is None:
                return _err(404, "issue not found")
            payload = json.loads((body or b"{}").decode("utf-8"))
            idem_key = headers_dict.get("Idempotency-Key")
            if idem_key and idem_key in self.idempotency_store:
                return _ok(self.idempotency_store[idem_key], status=200)
            content = str(payload.get("content", "")).strip()
            if not content:
                return _err(400, "content is required")
            created = {
                "id": f"cmt-{uuid4().hex[:8]}",
                "issue_id": iid,
                "author_type": "member",
                "author_id": MEMBER_ID_ME,
                "content": content,
                "type": "comment",
                "parent_id": payload.get("parent_id"),
                "created_at": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
                "updated_at": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
                "trigger_outcomes": [
                    {
                        "target_type": "agent",
                        "target_id": AGENT_ID_BOT,
                        "status": "steered" if payload.get("steer") else "triggered",
                    }
                ],
            }
            self.comments.setdefault(iid, []).append(created)
            if idem_key:
                self.idempotency_store[idem_key] = created
            return _ok(created, status=201)

        if method == "GET" and path.startswith("/api/issues/"):
            ref = path[len("/api/issues/") :]
            iid = self._resolve_issue_id(ref)
            if iid is None:
                return _err(404, "issue not found")
            return _ok(self.issues[iid])

        if method == "POST" and path.startswith("/api/inbox/issues/") and path.endswith("/read"):
            ref = path[len("/api/inbox/issues/") : -len("/read")]
            iid = self._resolve_issue_id(ref)
            if iid is None:
                return _err(404, "issue not found")
            marked = 0
            for item in self.inbox:
                if item.get("issue_id") == iid and not item.get("read"):
                    item["read"] = True
                    marked += 1
            return _ok({"issue_id": iid, "marked_read": marked})

        if method == "POST" and path.startswith("/api/inbox/") and path.endswith("/read"):
            item_id = path[len("/api/inbox/") : -len("/read")]
            for item in self.inbox:
                if item["id"] == item_id:
                    item["read"] = True
                    return _ok(item)
            return _err(404, "inbox item not found")

        return _err(404, f"unhandled mock route: {method} {path}")


class _FlakyNotificationFacade:
    """Wraps FakeNotificationFacade to simulate transient Host publish failures & idempotency."""

    def __init__(self, inner: Any) -> None:
        self._inner = inner
        self.fail_next_publish: int = 0
        self.published: list[PublishNotificationRequest] = []
        self._by_key: dict[tuple[str, str, str, str | None], PublishNotificationRequest] = {}

    async def publish(self, request: PublishNotificationRequest) -> NotificationPublishReceipt:
        if self.fail_next_publish > 0:
            self.fail_next_publish -= 1
            raise RuntimeError("transient_host_publish_error")
        if not request.ask_agent and request.agent_intent:
            raise ValueError("agent_intent requires ask_agent=true")
        key = (
            request.event_key,
            request.target.target_type,
            request.target.target_id,
            request.target.conversation_id,
        )
        if key in self._by_key:
            assert self._by_key[key] == request, "idempotent replay must match original payload"
            return NotificationPublishReceipt(
                notification_id=uuid4().hex,
                source_event_id=1,
                event_created=False,
                delivery_enqueued=False,
                agent_turn_enqueued=False,
                deduplicated=True,
            )
        self._by_key[key] = request
        self.published.append(request)
        return await self._inner.publish(request)

    async def grant_target(
        self, target: NotificationTarget, *, bot_user_id: str
    ) -> BackgroundTargetGrantView:
        return await self._inner.grant_target(target, bot_user_id=bot_user_id)

    async def revoke_target(self, target: NotificationTarget) -> bool:
        return await self._inner.revoke_target(target)

    async def list_grants(self) -> tuple[BackgroundTargetGrantView, ...]:
        return await self._inner.list_grants()

    async def status(self) -> Mapping[str, int]:
        return await self._inner.status()


def _ok(data: Any, *, status: int = 200) -> PluginResult:
    return PluginResult(
        ok=True,
        data={"status_code": status, "body": json.dumps(data, ensure_ascii=False), "headers": {}},
    )


def _err(status: int, message: str) -> PluginResult:
    return PluginResult(
        ok=False,
        data={"status_code": status, "body": json.dumps({"error": message}), "headers": {}},
        error_code="http.upstream_error",
        detail="upstream returned a non-success status",
    )


def _inbox_item(
    *,
    item_id: str,
    item_type: str,
    body: str,
    created_at: str,
    read: bool = False,
    archived: bool = False,
    actor_type: str = "agent",
    actor_id: str = AGENT_ID_BOT,
    comment_id: str = COMMENT_ID_1,
) -> dict[str, Any]:
    return {
        "id": item_id,
        "workspace_id": WS_ID,
        "recipient_type": "member",
        "recipient_id": MEMBER_ID_ME,
        "type": item_type,
        "severity": "info",
        "issue_id": ISSUE_ID,
        "issue_identifier": "PRJ-42",
        "title": "Deployment rollout approval",
        "issue_title": "Deployment rollout approval",
        "issue_status": "in_review",
        "issue_priority": "high",
        "body": body,
        "read": read,
        "archived": archived,
        "created_at": created_at,
        "actor_type": actor_type,
        "actor_id": actor_id,
        "details": {"comment_id": comment_id, "mention_via": "member"},
    }


@pytest.mark.asyncio
async def test_e2e_multica_monitor_full_flow_and_failure_modes(tmp_path: Path) -> None:
    from multica_monitor import MulticaMonitorPlugin

    # 1. Host Plugin API 9.0 contract test (installed directory name == manifest.id)
    installed_dir = tmp_path / "multica-monitor"
    installed_dir.mkdir()
    shutil.copy2(PLUGIN_ROOT / "plugin.toml", installed_dir / "plugin.toml")
    shutil.copytree(PLUGIN_ROOT / "multica_monitor", installed_dir / "multica_monitor")
    contract_report = await run_plugin_contract_tests(installed_dir, yuki_version="4.0.2")
    assert contract_report.passed, contract_report.model_dump_json(indent=2)

    # 2. Boot plugin with realistic mock Multica API + flaky Host notification layer
    plugin = MulticaMonitorPlugin()
    registrar = _CapturingRegistrar()
    await plugin.register(registrar)
    assert set(registrar.tools) == {
        "multica_list_inbox",
        "multica_get_issue",
        "multica_list_comments",
        "multica_add_comment",
        "multica_mark_inbox_read",
        "multica_list_people",
    }
    assert "multica" in registrar.commands
    assert "multica_monitor" in registrar.background_services

    server = _MockMulticaServer()
    ctx = FakePluginContext(
        plugin_id="multica-monitor",
        secrets=FakeSecretsFacade({"MULTICA_TOKEN": "mul_test_token_value"}),
    )
    ctx.http = server  # type: ignore[assignment]
    flaky_notifications = _FlakyNotificationFacade(ctx.notifications)
    ctx.notifications = flaky_notifications  # type: ignore[assignment]

    await plugin.start(ctx)

    # 3. Unconfigured workspace tool failure case
    get_issue_tool = registrar.tools["multica_get_issue"]
    unconfigured_result = await get_issue_tool.handler(get_issue_tool.input_model(issue="PRJ-42"))
    assert unconfigured_result.ok is False
    assert unconfigured_result.error_code == "multica.workspace_not_configured"

    # 4. Superuser command adds workspace + grants target
    cmd = registrar.commands["multica"]
    add_res = await cmd.handler(
        cmd.argument_model(
            text=f"add {WS_ID} private:{PERSON_ID}:conversation:{CONV_ID} {WS_SLUG} 'Demo Team'"
        )
    )
    assert add_res.ok, add_res.text
    assert (
        "private",
        PERSON_ID,
        CONV_ID,
    ) in ctx.notifications._inner.grants

    # 5. Initial baseline sync MUST NOT spam historical unread mentions
    server.inbox = [
        _inbox_item(
            item_id="inbox-old-1",
            item_type="mentioned",
            body=f"[@Owner](mention://member/{MEMBER_ID_ME}) Historical mention",
            created_at="2026-12-10T10:00:00Z",
        ),
        _inbox_item(
            item_id="inbox-old-2",
            item_type="new_comment",
            body="Historical comment",
            created_at="2026-12-10T10:05:00Z",
        ),
    ]
    assert plugin._holder.poller is not None
    await plugin._holder.poller.poll_all()
    assert len(flaky_notifications.published) == 0

    # 6. Upstream 500 error increments consecutive_failures without breaking state, then recovers
    server.fail_next_inbox_status = 500
    await plugin._holder.poller.poll_all()
    obs_after_err = await plugin.observe(
        _FakeObservationContext(ctx), PluginObservationRequest(limit=10)
    )
    assert obs_after_err["workspaces"][0]["consecutive_failures"] == 1
    assert obs_after_err["workspaces"][0]["error_category"] == "multica_http_500"

    # 7. New events: long mention, non-mention, read mention, archived mention
    long_body = (
        f"[@Owner](mention://member/{MEMBER_ID_ME}) [@Alice](mention://member/{MEMBER_ID_ALICE}) "
        "Please approve cutover.\n" + ("Detail line for cutover verification. " * 60)
    )
    server.inbox = [
        _inbox_item(
            item_id="inbox-new-comment",
            item_type="new_comment",
            body="Unrelated comment",
            created_at="2026-12-10T12:01:00Z",
        ),
        _inbox_item(
            item_id="inbox-read-mention",
            item_type="mentioned",
            body="Already read",
            created_at="2026-12-10T12:02:00Z",
            read=True,
        ),
        _inbox_item(
            item_id="inbox-archived-mention",
            item_type="mentioned",
            body="Archived mention",
            created_at="2026-12-10T12:03:00Z",
            archived=True,
        ),
        _inbox_item(
            item_id="inbox-new-mention-2",
            item_type="mentioned",
            body=long_body,
            created_at="2026-12-10T12:05:00Z",
            comment_id=COMMENT_ID_2,
        ),
        _inbox_item(
            item_id="inbox-new-mention-1",
            item_type="mentioned",
            body=f"[@Owner](mention://member/{MEMBER_ID_ME}) First new mention",
            created_at="2026-12-10T12:04:00Z",
            actor_type="member",
            actor_id=MEMBER_ID_ALICE,
            comment_id=COMMENT_ID_1,
        ),
        *server.inbox,
    ]

    # Simulate transient Host publish failure -> pending must persist and replay identically!
    flaky_notifications.fail_next_publish = 1
    await plugin._holder.poller.poll_all()
    assert len(flaky_notifications.published) == 0

    # Recovery poll drains pending queue cleanly in chronological order (mention-1 before mention-2)
    await plugin._holder.poller.poll_all()
    assert len(flaky_notifications.published) == 2
    first_req, second_req = flaky_notifications.published
    assert first_req.event_key == f"multica:{WS_ID}:inbox-new-mention-1"
    assert second_req.event_key == f"multica:{WS_ID}:inbox-new-mention-2"
    assert first_req.target == NotificationTarget(
        target_type="private", target_id=PERSON_ID, conversation_id=CONV_ID
    )
    assert first_req.ask_agent is True
    assert first_req.text == ""
    assert "member:Alice" in first_req.summary
    assert "PRJ-42" in first_req.summary
    assert COMMENT_ID_1 in first_req.summary
    assert f"https://multica.ai/{WS_SLUG}/issues/{ISSUE_ID}" in first_req.summary

    assert len(second_req.summary) <= 1200
    assert "@Owner" in second_req.summary
    assert "mention://member/" not in second_req.summary
    assert "[正文已截短]" in second_req.summary
    assert "agent:worker_agent" in second_req.summary

    # Re-polling identical inbox must NOT publish duplicates
    await plugin._holder.poller.poll_all()
    assert len(flaky_notifications.published) == 2

    # 8. Agent tools end-to-end (inbox, people, issue, comments, add_comment, mark_read)
    list_inbox = registrar.tools["multica_list_inbox"]
    inbox_out = await list_inbox.handler(list_inbox.input_model(types=("mentioned",), limit=10))
    assert inbox_out.total_returned == 3
    assert any(
        item.id == "inbox-new-mention-1" and item.actor == "member:Alice"
        for item in inbox_out.items
    )

    list_people = registrar.tools["multica_list_people"]
    people_out = await list_people.handler(list_people.input_model())
    assert any(
        p.mention == f"[@worker_agent](mention://agent/{AGENT_ID_BOT})" for p in people_out.agents
    )
    assert any(
        p.mention == f"[@Alice](mention://member/{MEMBER_ID_ALICE})" for p in people_out.members
    )

    issue_out = await get_issue_tool.handler(
        get_issue_tool.input_model(issue="PRJ-42", recent_comments=5)
    )
    assert issue_out.identifier == "PRJ-42"
    assert issue_out.assignee == "member:Owner"
    assert len(issue_out.recent_comments) == 1
    assert issue_out.recent_comments[0].author == "agent:worker_agent"
    assert issue_out.recent_comments[0].created_at == "2026-12-10T19:55:00+08:00"
    inbox_times = {item.id: item.created_at for item in inbox_out.items}
    assert inbox_times["inbox-new-mention-1"] == "2026-12-10T20:04:00+08:00"

    add_comment = registrar.tools["multica_add_comment"]
    blank_res = await add_comment.handler(add_comment.input_model(issue="PRJ-42", content="   "))
    assert blank_res.ok is False
    assert blank_res.error_code == "multica.invalid_arguments"

    reply_text = f"[@worker_agent](mention://agent/{AGENT_ID_BOT}) Approved, go ahead."
    created_1 = await add_comment.handler(
        add_comment.input_model(
            issue="PRJ-42",
            content=reply_text,
            parent_id=COMMENT_ID_1,
            steer=True,
            idempotency_key="yuki-e2e-idem-1",
        )
    )
    created_2 = await add_comment.handler(
        add_comment.input_model(
            issue="PRJ-42",
            content=reply_text,
            parent_id=COMMENT_ID_1,
            steer=True,
            idempotency_key="yuki-e2e-idem-1",
        )
    )
    assert created_1.id == created_2.id
    assert created_1.parent_id == COMMENT_ID_1
    assert created_1.created_at.endswith("+08:00")
    assert len(server.comments[ISSUE_ID]) == 2  # idempotent replay did NOT create a 3rd comment

    list_comments = registrar.tools["multica_list_comments"]
    thread_comments = await list_comments.handler(
        list_comments.input_model(issue="PRJ-42", parent_id=COMMENT_ID_1)
    )
    assert len(thread_comments.comments) == 1
    assert thread_comments.comments[0].id == created_1.id

    mark_read = registrar.tools["multica_mark_inbox_read"]
    bad_mark = await mark_read.handler(mark_read.input_model())
    assert bad_mark.ok is False
    assert bad_mark.error_code == "multica.invalid_arguments"

    mark_ok = await mark_read.handler(mark_read.input_model(inbox_item_id="inbox-new-mention-1"))
    assert mark_ok.marked_read == 1
    assert any(x["id"] == "inbox-new-mention-1" and x["read"] is True for x in server.inbox)

    # 9. Command status + observe + invalid cursor failure
    status_res = await cmd.handler(cmd.argument_model(text="status"))
    assert status_res.ok and "Demo Team" in status_res.text
    assert "+08:00" in status_res.text and "+00:00" not in status_res.text

    obs_final = await plugin.observe(
        _FakeObservationContext(ctx), PluginObservationRequest(limit=10)
    )
    assert obs_final["workspaces"][0]["consecutive_failures"] == 0
    assert obs_final["workspaces"][0]["accepted"] == 2
    assert obs_final["workspaces"][0]["pending_count"] == 0

    with pytest.raises(ValueError, match="cursor"):
        await plugin.observe(
            _FakeObservationContext(ctx),
            PluginObservationRequest(cursor="nonexistent-workspace", limit=10),
        )

    # 10. Missing secret failure mode (must not leak secret or crash)
    ctx_no_secret = FakePluginContext(plugin_id="multica-monitor")
    ctx_no_secret.http = server  # type: ignore[assignment]
    plugin_no_secret = MulticaMonitorPlugin()
    reg2 = _CapturingRegistrar()
    await plugin_no_secret.register(reg2)
    await plugin_no_secret.start(ctx_no_secret)
    await ctx_no_secret.config.set("default_workspace_id", WS_ID)
    no_secret_res = await reg2.tools["multica_list_inbox"].handler(
        reg2.tools["multica_list_inbox"].input_model()
    )
    assert no_secret_res.ok is False
    assert no_secret_res.error_code == "multica.secret_missing"

    await plugin.stop()
    await plugin.stop()  # idempotent stop
    await plugin_no_secret.stop()

    # Emit reproducible E2E verification artifact
    ARTIFACT_PATH.parent.mkdir(parents=True, exist_ok=True)
    artifact = {
        "plugin_id": "multica-monitor",
        "plugin_api": "9.0",
        "contract_test_passed": contract_report.passed,
        "registered_tools": sorted(registrar.tools),
        "registered_commands": sorted(registrar.commands),
        "registered_background_services": sorted(registrar.background_services),
        "published_notifications": [
            {
                "event_key": req.event_key,
                "event_type": req.event_type,
                "ask_agent": req.ask_agent,
                "text_length": len(req.text),
                "summary_length": len(req.summary),
                "summary_preview": req.summary[:240],
            }
            for req in flaky_notifications.published
        ],
        "created_comment": {
            "id": created_1.id,
            "idempotent_replay_matched": created_1.id == created_2.id,
            "parent_id": created_1.parent_id,
            "total_issue_comments_after_replay": len(server.comments[ISSUE_ID]),
        },
        "observation_snapshot": obs_final,
    }
    ARTIFACT_PATH.write_text(
        json.dumps(artifact, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )
