from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import Sequence
from dataclasses import fields
from typing import Any

import websockets

from threadify.connection import Connection
from threadify.models import (
    ACTION_CONNECT,
    FIELD_ACTION,
    FIELD_API_KEY,
    FIELD_MAX_IN_FLIGHT,
    FIELD_MESSAGE,
    FIELD_SERVICE_NAME,
    FIELD_STATUS,
    STATUS_SUCCESS,
    ConnectOptions,
    engine_endpoints,
    require_non_empty,
)


def _copy_connect_options(src: ConnectOptions) -> ConnectOptions:
    data = {f.name: getattr(src, f.name) for f in fields(ConnectOptions)}
    if data.get("steps") is not None:
        data["steps"] = list(data["steps"])
    return ConnectOptions(**data)


def _build_connect_options(
    *,
    base: ConnectOptions | None,
    service_name: str | None,
    debug: bool | None,
    max_in_flight: int | None,
    connect_timeout: float | None,
    logger: logging.Logger | None = None,
    transport: str | None = None,
    steps: Sequence[Any] | None = None,
    step_concurrency: int | None = None,
) -> ConnectOptions:
    cfg = _copy_connect_options(base) if base else ConnectOptions()

    if service_name is not None:
        cfg.service_name = service_name
    if debug is not None:
        cfg.debug = debug
    if max_in_flight is not None:
        cfg.max_in_flight = max_in_flight
    if connect_timeout is not None:
        cfg.connect_timeout = connect_timeout
    if logger is not None:
        cfg.logger = logger
    if transport is not None:
        cfg.transport = transport
    if steps is not None:
        if isinstance(steps, (str, bytes)) or not isinstance(steps, Sequence):
            raise TypeError("steps must be a sequence of step(...) definitions")
        cfg.steps = list(steps)
    if step_concurrency is not None:
        cfg.step_concurrency = step_concurrency

    cfg.with_defaults()
    cfg.validate()
    return cfg


class Threadify:
    """Factory for creating Threadify connections."""

    FOR_EXTERNAL = "external"
    FOR_OBSERVER = "observer"
    FOR_PARTICIPANT = "participant"

    @staticmethod
    async def connect(
        engine_url: str,
        api_key: str,
        *,
        service_name: str | None = None,
        debug: bool | None = None,
        max_in_flight: int | None = None,
        connect_timeout: float | None = None,
        logger: logging.Logger | None = None,
        options: ConnectOptions | None = None,
        transport: str | None = None,
        steps: Sequence[Any] | None = None,
        step_concurrency: int | None = None,
    ) -> Connection:
        """Connect to your Threadify Engine.

        ``engine_url`` is your Engine's base URL, e.g. ``https://threadify.example.com``;
        the SDK derives its WebSocket and GraphQL paths, including any proxy prefix.
        """
        ws_url, graphql_url = engine_endpoints(engine_url)
        require_non_empty("api_key", api_key)

        cfg = _build_connect_options(
            base=options,
            service_name=service_name,
            debug=debug,
            max_in_flight=max_in_flight,
            connect_timeout=connect_timeout,
            logger=logger,
            transport=transport,
            steps=steps,
            step_concurrency=step_concurrency,
        )

        try:
            if cfg.transport == "grpc":
                from threadify.grpc_transport import GRPCTransport

                ws = GRPCTransport(engine_url, connect_timeout=cfg.connect_timeout)
            else:
                ws = await asyncio.wait_for(
                    websockets.connect(ws_url),
                    timeout=cfg.connect_timeout,
                )
        except Exception as exc:
            from threadify.waiting import http_error

            response = getattr(exc, "response", None)
            status = getattr(response, "status_code", None) or getattr(exc, "status_code", None)
            if isinstance(status, int):
                raise http_error(status, f"Threadify connection rejected: HTTP {status}") from exc
            raise

        connect_msg = {
            FIELD_ACTION: ACTION_CONNECT,
            FIELD_API_KEY: api_key,
            FIELD_SERVICE_NAME: cfg.service_name,
            FIELD_MAX_IN_FLIGHT: cfg.max_in_flight,
        }
        try:
            if cfg.transport == "grpc":
                await asyncio.wait_for(ws.send_message(connect_msg), timeout=cfg.connect_timeout)
            else:
                await ws.send(json.dumps(connect_msg))
            raw = await asyncio.wait_for(ws.recv(), timeout=cfg.connect_timeout)
            resp = raw if isinstance(raw, dict) else json.loads(raw)
            if resp.get(FIELD_ACTION) != ACTION_CONNECT or resp.get(FIELD_STATUS) != STATUS_SUCCESS:
                raise ConnectionError(resp.get(FIELD_MESSAGE, "connection failed"))
        except BaseException:
            await ws.close()
            raise

        conn = Connection(
            ws=ws,
            api_key=api_key,
            service_name=cfg.service_name,
            graphql_url=graphql_url,
            debug=cfg.debug,
            max_in_flight=cfg.max_in_flight,
            logger=cfg.logger,
        )

        if cfg.steps:
            try:
                await conn._job_runner.register(cfg.steps, cfg.step_concurrency)
            except BaseException:
                await conn.close(timeout=0)
                raise

        return conn

    @staticmethod
    def create(
        engine_url: str,
        api_key: str,
        *,
        service_name: str | None = None,
        debug: bool | None = None,
        max_in_flight: int | None = None,
        connect_timeout: float | None = None,
        logger: logging.Logger | None = None,
        options: ConnectOptions | None = None,
        transport: str | None = None,
        steps: Sequence[Any] | None = None,
        step_concurrency: int | None = None,
    ) -> ThreadifyFactory:
        engine_endpoints(engine_url)  # fail early on a missing or invalid URL
        cfg = _build_connect_options(
            base=options,
            service_name=service_name,
            debug=debug,
            max_in_flight=max_in_flight,
            connect_timeout=connect_timeout,
            logger=logger,
            transport=transport,
            steps=steps,
            step_concurrency=step_concurrency,
        )
        return ThreadifyFactory(
            engine_url=engine_url,
            api_key=api_key,
            options=cfg,
        )


class ThreadifyFactory:
    def __init__(
        self,
        engine_url: str,
        api_key: str,
        options: ConnectOptions,
    ):
        self._engine_url = engine_url
        self._api_key = api_key
        self._options = _copy_connect_options(options)

    async def connect(self) -> Connection:
        return await Threadify.connect(self._engine_url, self._api_key, options=self._options)
