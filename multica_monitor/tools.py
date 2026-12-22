"""Superuser Agent tools for inspecting Multica issues/inbox and posting replies."""

from __future__ import annotations

from typing import Any

from pydantic import BaseModel, Field
from yuki_plugin_sdk.context import PluginContext
from yuki_plugin_sdk.models import PermissionLevel, RetryPolicy, RiskClass, StrictModel
from yuki_plugin_sdk.registrar import PluginRegistrar, ToolMetadata, ToolRegistration
from yuki_plugin_sdk.results import ToolResult

from .client import ActorDirectory, MulticaApiError, MulticaClient
from .config import MulticaMonitorConfig, WorkspaceSubscription, issue_web_url, load_config
from .polling import beijing_time, render_readable_mentions

# --- Input / Output Models ---


class ListInboxInput(StrictModel):
    workspace_id: str | None = Field(default=None, max_length=64)
    unread_only: bool = True
    types: tuple[str, ...] = Field(default=(), max_length=16)
    limit: int = Field(default=20, ge=1, le=50)


class InboxItemView(StrictModel):
    id: str
    type: str
    issue_id: str
    issue_identifier: str
    title: str
    issue_status: str
    issue_priority: str
    actor: str
    comment_id: str
    read: bool
    created_at: str
    url: str
    body_preview: str


class ListInboxOutput(StrictModel):
    workspace_id: str
    workspace_name: str
    total_returned: int
    items: tuple[InboxItemView, ...]


class GetIssueInput(StrictModel):
    issue: str = Field(
        min_length=1, max_length=64, description="Issue identifier (e.g. DON-20) or UUID."
    )
    workspace_id: str | None = Field(default=None, max_length=64)
    recent_comments: int = Field(default=10, ge=0, le=50)


class CommentView(StrictModel):
    id: str
    parent_id: str | None = None
    author: str
    author_type: str
    author_id: str
    created_at: str
    resolved: bool
    pinned: bool
    content: str


class GetIssueOutput(StrictModel):
    workspace_id: str
    id: str
    identifier: str
    title: str
    status: str
    priority: str
    assignee: str
    labels: tuple[str, ...]
    url: str
    description: str
    total_comments: int
    recent_comments: tuple[CommentView, ...]


class ListCommentsInput(StrictModel):
    issue: str = Field(
        min_length=1, max_length=64, description="Issue identifier (e.g. DON-20) or UUID."
    )
    workspace_id: str | None = Field(default=None, max_length=64)
    parent_id: str | None = Field(default=None, max_length=64)
    tail: int = Field(default=20, ge=1, le=50)


class ListCommentsOutput(StrictModel):
    workspace_id: str
    issue: str
    total_matching: int
    comments: tuple[CommentView, ...]


class AddCommentInput(StrictModel):
    issue: str = Field(
        min_length=1, max_length=64, description="Issue identifier (e.g. DON-20) or UUID."
    )
    content: str = Field(min_length=1, max_length=60_000)
    parent_id: str | None = Field(default=None, max_length=64)
    steer: bool = False
    idempotency_key: str | None = Field(default=None, max_length=255)
    workspace_id: str | None = Field(default=None, max_length=64)


class TriggerOutcomeView(StrictModel):
    target_type: str = ""
    target_id: str = ""
    status: str = ""
    reason_code: str = ""


class AddCommentOutput(StrictModel):
    id: str
    issue_id: str
    parent_id: str | None = None
    created_at: str
    url: str
    trigger_outcomes: tuple[TriggerOutcomeView, ...] = ()


class MarkInboxReadInput(StrictModel):
    inbox_item_id: str | None = Field(default=None, max_length=64)
    issue: str | None = Field(default=None, max_length=64)
    workspace_id: str | None = Field(default=None, max_length=64)


class MarkInboxReadOutput(StrictModel):
    workspace_id: str
    scope: str
    marked_read: int


class ListPeopleInput(StrictModel):
    workspace_id: str | None = Field(default=None, max_length=64)
    include_archived_agents: bool = False


class PersonOrAgentView(StrictModel):
    kind: str
    id: str
    name: str
    role_or_status: str
    mention: str


class ListPeopleOutput(StrictModel):
    workspace_id: str
    workspace_name: str
    members: tuple[PersonOrAgentView, ...]
    agents: tuple[PersonOrAgentView, ...]


def _tool_error(code: str, detail: str, *, mutation_committed: bool | None = None) -> ToolResult:
    return ToolResult(
        ok=False,
        error_code=code,
        detail=detail[:1000],
        mutation_committed=mutation_committed,
    )


def _format_comment(raw: dict[str, Any], directory: ActorDirectory | None) -> CommentView:
    author_type = str(raw.get("author_type") or "").strip()
    author_id = str(raw.get("author_id") or "").strip()
    author = (
        directory.format_actor(author_type, author_id)
        if directory is not None
        else (f"{author_type}:{author_id}" if author_id else author_type or "system")
    )
    parent = raw.get("parent_id")
    parent_id = str(parent).strip() if isinstance(parent, str) and parent.strip() else None
    content = str(raw.get("content") or "")
    if len(content) > 4000:
        content = content[:4000] + " [已截短]"
    return CommentView(
        id=str(raw.get("id") or ""),
        parent_id=parent_id,
        author=author,
        author_type=author_type,
        author_id=author_id,
        created_at=beijing_time(raw.get("created_at")),
        resolved=bool(raw.get("resolved_at")),
        pinned=bool(raw.get("pinned_at")),
        content=content,
    )


class MulticaTools:
    def __init__(self, holder: Any) -> None:
        self._holder = holder

    def _runtime(self) -> tuple[PluginContext, MulticaClient]:
        context = self._holder.context
        client = self._holder.client
        if context is None or client is None:
            raise RuntimeError("Multica Monitor is not running")
        return context, client

    async def _resolve(
        self, workspace_id: str | None
    ) -> (
        tuple[PluginContext, MulticaClient, MulticaMonitorConfig, WorkspaceSubscription]
        | ToolResult
    ):
        context, client = self._runtime()
        config = await load_config(context)
        sub = config.resolve_workspace(workspace_id)
        if sub is None:
            return _tool_error(
                "multica.workspace_not_configured",
                "尚未配置 Multica 工作区，请先用 multica 命令配置或传入 workspace_id。",
                mutation_committed=False,
            )
        return context, client, config, sub

    async def _safe_directory(
        self, client: MulticaClient, server_url: str, workspace_id: str
    ) -> ActorDirectory | None:
        try:
            return await client.get_directory(server_url, workspace_id)
        except MulticaApiError:
            return None

    async def list_inbox(self, raw: BaseModel) -> ListInboxOutput | ToolResult:
        args = ListInboxInput.model_validate(raw.model_dump())
        resolved = await self._resolve(args.workspace_id)
        if isinstance(resolved, ToolResult):
            return resolved
        _, client, config, sub = resolved
        try:
            rows = await client.list_inbox(config.server_url, sub.workspace_id)
        except MulticaApiError as exc:
            return _tool_error(f"multica.{exc.category}", str(exc))
        directory = await self._safe_directory(client, config.server_url, sub.workspace_id)
        type_filter = {t.strip() for t in args.types if t.strip()}
        filtered: list[InboxItemView] = []
        for item in rows:
            if item.get("archived") is True:
                continue
            if args.unread_only and item.get("read") is True:
                continue
            item_type = str(item.get("type") or "").strip()
            if type_filter and item_type not in type_filter:
                continue
            issue_id = str(item.get("issue_id") or "").strip()
            identifier = str(item.get("issue_identifier") or issue_id).strip()
            raw_details = item.get("details")
            details: dict[str, Any] = raw_details if isinstance(raw_details, dict) else {}
            comment_id = str(item.get("comment_id") or details.get("comment_id") or "").strip()
            actor_type = str(item.get("actor_type") or "").strip()
            actor_id = str(item.get("actor_id") or "").strip()
            actor = (
                directory.format_actor(actor_type, actor_id)
                if directory is not None
                else (f"{actor_type}:{actor_id}" if actor_id else actor_type or "system")
            )
            body = render_readable_mentions(
                str(item.get("body") or item.get("summary") or "").strip()
            )
            preview = body[:400] + ("…" if len(body) > 400 else "")
            filtered.append(
                InboxItemView(
                    id=str(item.get("id") or ""),
                    type=item_type,
                    issue_id=issue_id,
                    issue_identifier=identifier,
                    title=str(item.get("issue_title") or item.get("title") or "")[:200],
                    issue_status=str(item.get("issue_status") or ""),
                    issue_priority=str(item.get("issue_priority") or ""),
                    actor=actor,
                    comment_id=comment_id,
                    read=bool(item.get("read")),
                    created_at=beijing_time(item.get("created_at")),
                    url=issue_web_url(config.app_url, sub.slug, issue_id or identifier),
                    body_preview=preview,
                )
            )
            if len(filtered) >= args.limit:
                break
        return ListInboxOutput(
            workspace_id=sub.workspace_id,
            workspace_name=sub.display_name(),
            total_returned=len(filtered),
            items=tuple(filtered),
        )

    async def get_issue(self, raw: BaseModel) -> GetIssueOutput | ToolResult:
        args = GetIssueInput.model_validate(raw.model_dump())
        resolved = await self._resolve(args.workspace_id)
        if isinstance(resolved, ToolResult):
            return resolved
        _, client, config, sub = resolved
        try:
            issue = await client.get_issue(config.server_url, sub.workspace_id, args.issue)
            comments_raw = (
                await client.list_comments(config.server_url, sub.workspace_id, args.issue)
                if args.recent_comments > 0
                else []
            )
        except MulticaApiError as exc:
            return _tool_error(f"multica.{exc.category}", str(exc))
        directory = await self._safe_directory(client, config.server_url, sub.workspace_id)
        assignee_type = str(issue.get("assignee_type") or "").strip()
        assignee_id = str(issue.get("assignee_id") or "").strip()
        assignee = (
            directory.format_actor(assignee_type, assignee_id)
            if assignee_id and directory is not None
            else (f"{assignee_type}:{assignee_id}" if assignee_id else "unassigned")
        )
        raw_labels = issue.get("labels")
        labels_list: list[Any] = raw_labels if isinstance(raw_labels, list) else []
        labels = tuple(
            str(lbl.get("name") or "").strip()
            for lbl in labels_list
            if isinstance(lbl, dict) and str(lbl.get("name") or "").strip()
        )
        issue_id = str(issue.get("id") or "")
        identifier = str(issue.get("identifier") or issue_id)
        desc = str(issue.get("description") or "")
        if len(desc) > 6000:
            desc = desc[:6000] + " [已截短]"
        live_comments = [c for c in comments_raw if not c.get("deleted_at")]
        tail_comments = tuple(
            _format_comment(c, directory) for c in live_comments[-args.recent_comments :]
        )
        return GetIssueOutput(
            workspace_id=sub.workspace_id,
            id=issue_id,
            identifier=identifier,
            title=str(issue.get("title") or ""),
            status=str(issue.get("status") or ""),
            priority=str(issue.get("priority") or ""),
            assignee=assignee,
            labels=labels,
            url=issue_web_url(config.app_url, sub.slug, issue_id or identifier),
            description=desc,
            total_comments=len(live_comments),
            recent_comments=tail_comments,
        )

    async def list_comments(self, raw: BaseModel) -> ListCommentsOutput | ToolResult:
        args = ListCommentsInput.model_validate(raw.model_dump())
        resolved = await self._resolve(args.workspace_id)
        if isinstance(resolved, ToolResult):
            return resolved
        _, client, config, sub = resolved
        try:
            comments_raw = await client.list_comments(
                config.server_url, sub.workspace_id, args.issue
            )
        except MulticaApiError as exc:
            return _tool_error(f"multica.{exc.category}", str(exc))
        directory = await self._safe_directory(client, config.server_url, sub.workspace_id)
        live = [c for c in comments_raw if not c.get("deleted_at")]
        if args.parent_id is not None and args.parent_id.strip():
            pid = args.parent_id.strip()
            live = [c for c in live if str(c.get("parent_id") or "").strip() == pid]
        return ListCommentsOutput(
            workspace_id=sub.workspace_id,
            issue=args.issue.strip(),
            total_matching=len(live),
            comments=tuple(_format_comment(c, directory) for c in live[-args.tail :]),
        )

    async def add_comment(self, raw: BaseModel) -> AddCommentOutput | ToolResult:
        args = AddCommentInput.model_validate(raw.model_dump())
        content = args.content.strip()
        if not content:
            return _tool_error(
                "multica.invalid_arguments",
                "评论正文不能为空。",
                mutation_committed=False,
            )
        resolved = await self._resolve(args.workspace_id)
        if isinstance(resolved, ToolResult):
            return resolved
        _, client, config, sub = resolved
        try:
            created = await client.add_comment(
                config.server_url,
                sub.workspace_id,
                args.issue,
                content=content,
                parent_id=args.parent_id,
                steer=args.steer,
                idempotency_key=args.idempotency_key,
            )
        except MulticaApiError as exc:
            return _tool_error(f"multica.{exc.category}", str(exc))
        raw_outcomes = created.get("trigger_outcomes")
        outcomes_list: list[Any] = raw_outcomes if isinstance(raw_outcomes, list) else []
        outcomes = tuple(
            TriggerOutcomeView(
                target_type=str(o.get("target_type") or ""),
                target_id=str(o.get("target_id") or ""),
                status=str(o.get("status") or ""),
                reason_code=str(o.get("reason_code") or ""),
            )
            for o in outcomes_list
            if isinstance(o, dict)
        )
        issue_id = str(created.get("issue_id") or args.issue.strip())
        parent = created.get("parent_id")
        return AddCommentOutput(
            id=str(created.get("id") or ""),
            issue_id=issue_id,
            parent_id=str(parent).strip() if isinstance(parent, str) and parent.strip() else None,
            created_at=beijing_time(created.get("created_at")),
            url=issue_web_url(config.app_url, sub.slug, issue_id),
            trigger_outcomes=outcomes,
        )

    async def mark_inbox_read(self, raw: BaseModel) -> MarkInboxReadOutput | ToolResult:
        args = MarkInboxReadInput.model_validate(raw.model_dump())
        has_item = bool(args.inbox_item_id and args.inbox_item_id.strip())
        has_issue = bool(args.issue and args.issue.strip())
        if has_item == has_issue:
            return _tool_error(
                "multica.invalid_arguments",
                "请二选一提供 inbox_item_id 或 issue。",
                mutation_committed=False,
            )
        resolved = await self._resolve(args.workspace_id)
        if isinstance(resolved, ToolResult):
            return resolved
        _, client, config, sub = resolved
        try:
            if has_item:
                assert args.inbox_item_id is not None
                await client.mark_inbox_read(
                    config.server_url, sub.workspace_id, args.inbox_item_id.strip()
                )
                return MarkInboxReadOutput(
                    workspace_id=sub.workspace_id,
                    scope=f"inbox_item:{args.inbox_item_id.strip()}",
                    marked_read=1,
                )
            assert args.issue is not None
            issue_ref = args.issue.strip()
            # Resolve identifier like DON-20 to UUID if needed for /api/inbox/issues/{issueId}/read.
            issue_obj = await client.get_issue(config.server_url, sub.workspace_id, issue_ref)
            issue_uuid = str(issue_obj.get("id") or issue_ref)
            res = await client.mark_issue_inbox_read(
                config.server_url, sub.workspace_id, issue_uuid
            )
            marked = res.get("marked_read")
            return MarkInboxReadOutput(
                workspace_id=sub.workspace_id,
                scope=f"issue:{issue_uuid}",
                marked_read=marked if isinstance(marked, int) else 1,
            )
        except MulticaApiError as exc:
            return _tool_error(f"multica.{exc.category}", str(exc))

    async def list_people(self, raw: BaseModel) -> ListPeopleOutput | ToolResult:
        args = ListPeopleInput.model_validate(raw.model_dump())
        resolved = await self._resolve(args.workspace_id)
        if isinstance(resolved, ToolResult):
            return resolved
        _, client, config, sub = resolved
        try:
            directory = await client.get_directory(
                config.server_url, sub.workspace_id, force_refresh=True
            )
        except MulticaApiError as exc:
            return _tool_error(f"multica.{exc.category}", str(exc))
        members = tuple(
            PersonOrAgentView(
                kind="member",
                id=uid,
                name=str(row.get("name") or ""),
                role_or_status=str(row.get("role") or ""),
                mention=f"[@{row.get('name') or uid}](mention://member/{uid})",
            )
            for uid, row in sorted(
                directory.members.items(),
                key=lambda pair: str(pair[1].get("name") or "").casefold(),
            )
        )
        agents = tuple(
            PersonOrAgentView(
                kind="agent",
                id=aid,
                name=str(row.get("name") or ""),
                role_or_status=str(row.get("status") or ""),
                mention=f"[@{row.get('name') or aid}](mention://agent/{aid})",
            )
            for aid, row in sorted(
                directory.agents.items(), key=lambda pair: str(pair[1].get("name") or "").casefold()
            )
            if args.include_archived_agents or not row.get("archived_at")
        )
        return ListPeopleOutput(
            workspace_id=sub.workspace_id,
            workspace_name=sub.display_name(),
            members=members,
            agents=agents,
        )


def register_tools(registrar: PluginRegistrar, tools: MulticaTools) -> None:
    registrar.register_tool(
        ToolRegistration(
            metadata=ToolMetadata(
                name="multica_list_inbox",
                description=(
                    "列出 Multica 工作区当前的收件箱通知（支持只看未读与按类型如 mentioned 筛选）。"
                ),
                permission=PermissionLevel.SUPERUSER,
                risk=RiskClass.READ,
                timeout_seconds=20,
                retry_policy=RetryPolicy.TRANSIENT_ONCE,
                use_when=("查看 Multica 未读提醒或被 @ 的任务列表时",),
                tags=("multica", "inbox"),
            ),
            input_model=ListInboxInput,
            output_model=ListInboxOutput,
            handler=tools.list_inbox,
        )
    )
    registrar.register_tool(
        ToolRegistration(
            metadata=ToolMetadata(
                name="multica_get_issue",
                description=(
                    "按任务编号（如 DON-20）或 UUID 读取 Multica 任务详情、状态、负责人与最近评论。"
                ),
                permission=PermissionLevel.SUPERUSER,
                risk=RiskClass.READ,
                timeout_seconds=25,
                retry_policy=RetryPolicy.TRANSIENT_ONCE,
                use_when=("需要查看某个 Multica 任务的完整上下文或最近讨论时",),
                tags=("multica", "issue"),
            ),
            input_model=GetIssueInput,
            output_model=GetIssueOutput,
            handler=tools.get_issue,
        )
    )
    registrar.register_tool(
        ToolRegistration(
            metadata=ToolMetadata(
                name="multica_list_comments",
                description="读取 Multica 任务的评论列表，可按 parent_id 查看某条线程回复。",
                permission=PermissionLevel.SUPERUSER,
                risk=RiskClass.READ,
                timeout_seconds=20,
                retry_policy=RetryPolicy.TRANSIENT_ONCE,
                use_when=("需要翻看某个 Multica 任务的更多评论或某条评论线程时",),
                tags=("multica", "comments"),
            ),
            input_model=ListCommentsInput,
            output_model=ListCommentsOutput,
            handler=tools.list_comments,
        )
    )
    registrar.register_tool(
        ToolRegistration(
            metadata=ToolMetadata(
                name="multica_add_comment",
                description=(
                    "在 Multica 任务下发表评论或回复指定评论线程（parent_id）。"
                    "正文支持 Markdown 和 [@名字](mention://member/<uuid>) / "
                    "[@Agent](mention://agent/<uuid>) 提及；"
                    "可传 idempotency_key 防重发，steer=true 可补充指令到运行中 Agent。"
                ),
                permission=PermissionLevel.SUPERUSER,
                risk=RiskClass.SEND,
                timeout_seconds=25,
                retry_policy=RetryPolicy.NONE,
                use_when=("用户要求你回复某个 Multica 任务或评论时",),
                tags=("multica", "comment", "reply"),
            ),
            input_model=AddCommentInput,
            output_model=AddCommentOutput,
            handler=tools.add_comment,
        )
    )
    registrar.register_tool(
        ToolRegistration(
            metadata=ToolMetadata(
                name="multica_mark_inbox_read",
                description=(
                    "将单条 Multica 收件箱通知（inbox_item_id）"
                    "或某张任务下的全部通知（issue）标为已读。"
                ),
                permission=PermissionLevel.SUPERUSER,
                risk=RiskClass.MUTATE,
                timeout_seconds=20,
                retry_policy=RetryPolicy.TRANSIENT_ONCE,
                use_when=("用户确认已处理或回复完某个 Multica 提醒，需要标为已读时",),
                tags=("multica", "inbox"),
            ),
            input_model=MarkInboxReadInput,
            output_model=MarkInboxReadOutput,
            handler=tools.mark_inbox_read,
        )
    )
    registrar.register_tool(
        ToolRegistration(
            metadata=ToolMetadata(
                name="multica_list_people",
                description=(
                    "列出 Multica 工作区的人类成员和 AI Agent 及其精确 mention:// 提及语法。"
                ),
                permission=PermissionLevel.SUPERUSER,
                risk=RiskClass.READ,
                timeout_seconds=20,
                retry_policy=RetryPolicy.TRANSIENT_ONCE,
                use_when=("发评论前需要准确 @ 某个成员或 Agent 时",),
                tags=("multica", "people"),
            ),
            input_model=ListPeopleInput,
            output_model=ListPeopleOutput,
            handler=tools.list_people,
        )
    )
