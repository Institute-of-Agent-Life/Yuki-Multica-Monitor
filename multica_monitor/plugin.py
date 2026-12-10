"""Multica Monitor plugin entrypoint."""

from __future__ import annotations

import asyncio

from yuki_plugin_sdk.context import PluginContext
from yuki_plugin_sdk.models import PermissionLevel, RestartPolicy
from yuki_plugin_sdk.observation import (
    JsonObject,
    PluginObservationContext,
    PluginObservationRequest,
)
from yuki_plugin_sdk.registrar import (
    BackgroundServiceMetadata,
    BackgroundServiceRegistration,
    CommandMetadata,
    CommandRegistration,
    PluginRegistrar,
)

from .client import MulticaClient
from .commands import MulticaCommandArguments, MulticaCommands
from .config import MulticaMonitorConfig
from .observation import observe_workspaces
from .polling import MulticaPoller
from .tools import MulticaTools, register_tools


class _RuntimeHolder:
    context: PluginContext | None = None
    client: MulticaClient | None = None
    poller: MulticaPoller | None = None


class MulticaMonitorPlugin:
    def __init__(self) -> None:
        self._holder = _RuntimeHolder()
        self._stop = asyncio.Event()
        self._commands = MulticaCommands(self._holder)
        self._tools = MulticaTools(self._holder)

    async def observe(
        self, context: PluginObservationContext, request: PluginObservationRequest
    ) -> JsonObject:
        return await observe_workspaces(context, request)

    async def register(self, registrar: PluginRegistrar) -> None:
        registrar.register_config_schema(MulticaMonitorConfig)
        registrar.register_command(
            CommandRegistration(
                metadata=CommandMetadata(
                    name="multica",
                    short_alias="multica",
                    description="管理 Multica 工作区通知监控、事件类型、同步和测试。",
                    permission=PermissionLevel.SUPERUSER,
                    timeout_seconds=30,
                ),
                argument_model=MulticaCommandArguments,
                handler=self._commands.handle,
            )
        )
        register_tools(registrar, self._tools)
        registrar.register_background_service(
            BackgroundServiceRegistration(
                metadata=BackgroundServiceMetadata(
                    name="multica_monitor",
                    description="Poll configured Multica workspaces for inbox notifications.",
                    restart_policy=RestartPolicy.ON_FAILURE,
                    max_concurrency=1,
                ),
                runner=self.run,
            )
        )

    async def start(self, context: PluginContext) -> None:
        context.features.require("notification.facade.v1")
        context.features.require("http.credential.v1")
        self._stop.clear()
        client = MulticaClient(context)
        self._holder.context = context
        self._holder.client = client
        self._holder.poller = MulticaPoller(context, client, self._stop)

    async def stop(self) -> None:
        self._stop.set()
        self._holder.poller = None
        self._holder.client = None
        self._holder.context = None

    async def run(self) -> None:
        poller = self._holder.poller
        if poller is None:
            raise RuntimeError("Multica Monitor started without a PluginContext")
        await poller.run()
