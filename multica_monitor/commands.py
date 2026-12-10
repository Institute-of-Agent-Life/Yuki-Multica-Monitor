"""Superuser management command for Multica Monitor."""

from __future__ import annotations

import shlex
from datetime import UTC, datetime
from typing import Any, Literal, cast

from pydantic import BaseModel, Field
from yuki_plugin_sdk.context import PluginContext
from yuki_plugin_sdk.models import NotificationTarget, PublishNotificationRequest, StrictModel
from yuki_plugin_sdk.results import CommandResult

from .config import (
    DEFAULT_EVENT_TYPES,
    MulticaMonitorConfig,
    NotificationTargetConfig,
    WorkspaceSubscription,
    load_config,
    save_workspaces,
)
from .polling import MulticaPoller, target_key


class MulticaCommandArguments(StrictModel):
    text: str = Field(default="", max_length=2_000)


def _error(code: str, text: str) -> CommandResult:
    return CommandResult(ok=False, error_code=code, detail=text[:1000], text=text)


def _usage() -> str:
    return (
        "用法：\n"
        "- multica status\n"
        "- multica workspaces\n"
        "- multica add <workspace_id> "
        "<private:PersonID[:conversation:ConvID]|group:SpaceID[:conversation:ConvID]> "
        "[slug] [name]\n"
        "- multica remove <workspace_id> <target>\n"
        "- multica types <workspace_id> <mentioned,issue_assigned,...>\n"
        "- multica pause <workspace_id>\n"
        "- multica resume <workspace_id>\n"
        "- multica sync <workspace_id> [baseline|replay_recent]\n"
        "- multica test <workspace_id>"
    )


def _parse_target(raw: str) -> NotificationTargetConfig:
    parts = raw.strip().split(":")
    if len(parts) == 2 and parts[0] in {"private", "group"} and parts[1]:
        target_type: Literal["group", "private"] = "private" if parts[0] == "private" else "group"
        return NotificationTargetConfig(target_type=target_type, target_id=parts[1])
    if (
        len(parts) == 4
        and parts[0] in {"private", "group"}
        and parts[1]
        and parts[2] == "conversation"
        and parts[3]
    ):
        target_type = "private" if parts[0] == "private" else "group"
        return NotificationTargetConfig(
            target_type=target_type, target_id=parts[1], conversation_id=parts[3]
        )
    raise ValueError(
        "target must be private:<PersonID>[:conversation:<ConvID>] "
        "or group:<SpaceID>[:conversation:<ConvID>]"
    )


class MulticaCommands:
    def __init__(self, holder: Any) -> None:
        self._holder = holder

    def _context(self) -> PluginContext:
        ctx = self._holder.context
        if ctx is None:
            raise RuntimeError("Multica Monitor is not running")
        return cast(PluginContext, ctx)

    def _poller(self) -> MulticaPoller:
        poller = self._holder.poller
        if poller is None:
            raise RuntimeError("Multica poller is not running")
        return cast(MulticaPoller, poller)

    async def handle(self, raw: BaseModel) -> CommandResult:
        args = MulticaCommandArguments.model_validate(raw.model_dump())
        try:
            parts = shlex.split(args.text)
        except ValueError:
            return _error("multica.invalid_arguments", "命令参数引号未闭合。")
        action = parts[0].casefold() if parts else "status"
        context = self._context()
        config = await load_config(context)
        try:
            if action == "status":
                return await self._status(context, config)
            if action == "workspaces":
                return self._workspaces(config)
            if action == "add" and len(parts) >= 3:
                slug = parts[3] if len(parts) >= 4 else ""
                name = parts[4] if len(parts) >= 5 else ""
                return await self._add(context, parts[1], parts[2], slug, name)
            if action == "remove" and len(parts) == 3:
                return await self._remove(context, parts[1], parts[2])
            if action == "types" and len(parts) == 3:
                return await self._types(context, parts[1], parts[2])
            if action in {"pause", "resume"} and len(parts) == 2:
                return await self._toggle(context, parts[1], action == "resume")
            if action == "sync" and len(parts) in {2, 3}:
                mode = parts[2] if len(parts) == 3 else None
                if mode is not None and mode not in {"baseline", "replay_recent"}:
                    return _error(
                        "multica.invalid_arguments", "sync 模式只支持 baseline 或 replay_recent。"
                    )
                return await self._sync(context, config, parts[1], mode)
            if action == "test" and len(parts) == 2:
                return await self._test(context, config, parts[1])
        except ValueError as exc:
            return _error("multica.invalid_arguments", str(exc))
        except Exception as exc:
            context.logger.warning(
                "multica_command_failed action=%s error_category=%s",
                action,
                type(exc).__name__,
            )
            return _error("multica.command_failed", f"操作失败：{type(exc).__name__}")
        return _error("multica.invalid_arguments", _usage())

    async def _status(self, context: PluginContext, config: MulticaMonitorConfig) -> CommandResult:
        counts = await context.notifications.status()
        lines = [
            f"Multica Monitor：运行中，工作区 {len(config.workspaces)} 个"
            f"（间隔 {config.poll_interval_seconds}s）"
        ]
        poller = self._poller()
        for sub in config.workspaces:
            _, state = await poller.load_state(sub.workspace_id)
            status_label = "启用" if sub.enabled else "暂停"
            last_ok = state.last_success_at.isoformat() if state.last_success_at else "无"
            lines.append(
                f"- {sub.display_name()} ({sub.workspace_id})：{status_label}；"
                f"事件 {','.join(sub.event_types) or 'all'}；"
                f"上次成功 {last_ok}；"
                f"连续失败 {state.consecutive_failures}；"
                f"已接纳 {state.accepted} / 已过滤 {state.filtered}；"
                f"待提交 {len(state.pending)}"
            )
        lines.append(
            "Outbox pending={outbox_pending} failed={outbox_failed} uncertain={outbox_uncertain}；"
            "Turn pending={turn_pending} failed={turn_failed}".format(
                **{
                    k: counts.get(k, 0)
                    for k in (
                        "outbox_pending",
                        "outbox_failed",
                        "outbox_uncertain",
                        "turn_pending",
                        "turn_failed",
                    )
                }
            )
        )
        return CommandResult(text="\n".join(lines))

    @staticmethod
    def _workspaces(config: MulticaMonitorConfig) -> CommandResult:
        if not config.workspaces:
            return CommandResult(text="尚未配置 Multica 工作区。")
        lines = []
        for sub in config.workspaces:
            targets = ", ".join(target_key(t) for t in sub.targets) or "无"
            lines.append(
                f"{sub.display_name()} ({sub.workspace_id}) [{'on' if sub.enabled else 'off'}] "
                f"types={','.join(sub.event_types) or 'all'} → {targets}"
            )
        return CommandResult(text="\n".join(lines))

    async def _add(
        self,
        context: PluginContext,
        workspace_id: str,
        raw_target: str,
        slug: str,
        name: str,
    ) -> CommandResult:
        ws_id = workspace_id.strip()
        parsed_target = _parse_target(raw_target)
        grant = await context.notifications.grant_target(
            NotificationTarget(
                target_type=parsed_target.target_type,
                target_id=parsed_target.target_id,
                conversation_id=parsed_target.conversation_id,
            ),
            bot_user_id="",
        )
        saved_target = parsed_target.model_copy(update={"conversation_id": grant.conversation_id})
        config = await load_config(context)
        updated: list[WorkspaceSubscription] = []
        found = False
        for item in config.workspaces:
            if item.workspace_id == ws_id:
                found = True
                targets = list(item.targets)
                if not any(
                    t.target_type == saved_target.target_type
                    and t.target_id == saved_target.target_id
                    and t.conversation_id == saved_target.conversation_id
                    for t in targets
                ):
                    targets.append(saved_target)
                updated.append(
                    item.model_copy(
                        update={
                            "slug": slug or item.slug,
                            "name": name or item.name,
                            "targets": tuple(targets),
                        }
                    )
                )
            else:
                updated.append(item)
        if not found:
            updated.append(
                WorkspaceSubscription(
                    workspace_id=ws_id,
                    slug=slug,
                    name=name,
                    event_types=DEFAULT_EVENT_TYPES,
                    targets=(saved_target,),
                )
            )
        await save_workspaces(context, tuple(updated))
        if not config.default_workspace_id:
            await context.config.set("default_workspace_id", ws_id)
        return CommandResult(
            text=(
                f"已添加工作区 {name or slug or ws_id} → {target_key(saved_target)}（已授权目标）。"
            )
        )

    async def _remove(
        self, context: PluginContext, workspace_id: str, raw_target: str
    ) -> CommandResult:
        ws_id = workspace_id.strip()
        target = _parse_target(raw_target)
        config = await load_config(context)
        updated: list[WorkspaceSubscription] = []
        removed = False
        for item in config.workspaces:
            if item.workspace_id != ws_id:
                updated.append(item)
                continue
            remaining = tuple(
                t
                for t in item.targets
                if not (
                    t.target_type == target.target_type
                    and t.target_id == target.target_id
                    and (
                        target.conversation_id is None
                        or t.conversation_id == target.conversation_id
                    )
                )
            )
            if len(remaining) != len(item.targets):
                removed = True
            if remaining:
                updated.append(item.model_copy(update={"targets": remaining}))
        if not removed:
            return _error("multica.not_found", "未找到对应工作区或目标。")
        await save_workspaces(context, tuple(updated))
        return CommandResult(text=f"已移除 {ws_id} 的通知目标 {raw_target}。")

    async def _types(
        self, context: PluginContext, workspace_id: str, raw_types: str
    ) -> CommandResult:
        ws_id = workspace_id.strip()
        event_types = tuple(part.strip() for part in raw_types.split(",") if part.strip())
        config = await load_config(context)
        updated: list[WorkspaceSubscription] = []
        found = False
        for item in config.workspaces:
            if item.workspace_id == ws_id:
                found = True
                updated.append(item.model_copy(update={"event_types": event_types}))
            else:
                updated.append(item)
        if not found:
            return _error("multica.not_found", f"未找到工作区 {ws_id}。")
        await save_workspaces(context, tuple(updated))
        return CommandResult(
            text=f"已更新 {ws_id} 监听事件类型：{', '.join(event_types) or 'all'}。"
        )

    async def _toggle(
        self, context: PluginContext, workspace_id: str, enabled: bool
    ) -> CommandResult:
        ws_id = workspace_id.strip()
        config = await load_config(context)
        updated: list[WorkspaceSubscription] = []
        found = False
        for item in config.workspaces:
            if item.workspace_id == ws_id:
                found = True
                updated.append(item.model_copy(update={"enabled": enabled}))
            else:
                updated.append(item)
        if not found:
            return _error("multica.not_found", f"未找到工作区 {ws_id}。")
        await save_workspaces(context, tuple(updated))
        return CommandResult(text=f"工作区 {ws_id} 已{'恢复' if enabled else '暂停'}监控。")

    async def _sync(
        self,
        context: PluginContext,
        config: MulticaMonitorConfig,
        workspace_id: str,
        mode: str | None,
    ) -> CommandResult:
        sub = next((w for w in config.workspaces if w.workspace_id == workspace_id.strip()), None)
        if sub is None:
            return _error("multica.not_found", f"未找到工作区 {workspace_id}。")
        stats = await self._poller().poll_workspace(sub, config, initial_sync_override=mode)
        return CommandResult(
            text=(
                f"已同步 {sub.display_name()}：接纳 {stats['accepted']} 条，"
                f"过滤 {stats['filtered']} 条，待提交 {stats['pending']} 条。"
            )
        )

    async def _test(
        self, context: PluginContext, config: MulticaMonitorConfig, workspace_id: str
    ) -> CommandResult:
        sub = next((w for w in config.workspaces if w.workspace_id == workspace_id.strip()), None)
        if sub is None or not sub.targets:
            return _error("multica.not_found", f"工作区 {workspace_id} 不存在或未配置目标。")
        now = datetime.now(UTC)
        sent = 0
        for target in sub.targets:
            req = PublishNotificationRequest(
                event_key=f"multica:test:{sub.workspace_id}:{int(now.timestamp())}",
                event_type="multica_test",
                external_source="multica",
                target=NotificationTarget(
                    target_type=target.target_type,
                    target_id=target.target_id,
                    conversation_id=target.conversation_id,
                ),
                occurred_at=now,
                summary=f"Multica [{sub.display_name()}] 连通性测试事件。",
                payload={"workspace_id": sub.workspace_id, "test": True},
                text=f"【Multica Monitor】工作区 {sub.display_name()} 通知链路测试成功。"
                if target.send_text
                else "",
                ask_agent=target.ask_agent,
                agent_intent=(
                    "这是一条 Multica Monitor 连通性测试通知，"
                    "请通过 send 简短回复确认通知链路已通。"
                    if target.ask_agent
                    else ""
                ),
            )
            await context.notifications.publish(req)
            sent += 1
        return CommandResult(text=f"已向 {sent} 个目标发布 Multica 测试通知。")
