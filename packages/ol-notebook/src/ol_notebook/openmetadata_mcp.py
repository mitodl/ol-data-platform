"""Give marimo's AI assistant OpenMetadata's read-only MCP tools, as the user.

marimo starts this as a stdio MCP server (``ol-notebook openmetadata-mcp``) in a
JupyterHub single-user server, and it passes requests on to OpenMetadata's
``/mcp`` endpoint. marimo can connect to that endpoint directly, but only with
fixed headers, and the user's Keycloak token lasts a few minutes. Here each
request asks the hub for the current one, as ``ol_notebook.warehouse`` does for
StarRocks, so OpenMetadata applies the user's own permissions.

Only tools OpenMetadata marks read-only are offered. marimo runs whichever tool
the model picks without asking the user first, and the others edit the catalog.
"""

import os
import urllib.parse
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

import anyio
import anyio.to_thread
import httpx2
from mcp import Client, MCPError, types
from mcp.client.streamable_http import streamable_http_client
from mcp.server.lowlevel import Server
from mcp.server.stdio import stdio_server

from ol_notebook.warehouse import WarehouseAccessError, hub_id_token, token_claims

# For a whole request. Under marimo's 30s limit on a stdio tool call, so the
# model sees this error rather than marimo's timeout.
REQUEST_TIMEOUT_SECONDS = 25
# marimo asks for the tools once, at startup, and gives up on the server if that
# fails or takes more than 30s including starting this process. So the first
# listing is retried for as long as that leaves.
FIRST_LISTING_TIMEOUT_SECONDS = 20
RETRY_INTERVAL_SECONDS = 2
ROLES_CLAIM = "roles"


def openmetadata_token() -> str:
    """Return the hub user's Keycloak ID token, if OpenMetadata can take it.

    OpenMetadata reads a Keycloak token with no ``roles`` claim as a user with no
    roles, and some of its endpoints save that to the user (``/mcp`` doesn't in
    2.1.1). So a token without the claim is refused here.

    :returns: The user's Keycloak ID token.
    :rtype: str
    :raises WarehouseAccessError: If the hub can't be reached or has no token, or
        the token lacks the claim.
    """
    try:
        token = hub_id_token()
    except OSError as error:
        msg = "JupyterHub didn't answer a request for your login. Try again."
        raise WarehouseAccessError(msg) from error
    if ROLES_CLAIM not in token_claims(token):
        msg = (
            f"Your JupyterHub login has no {ROLES_CLAIM} claim for OpenMetadata, so"
            " its tools are unavailable. Sign out of JupyterHub and in again; if"
            " that doesn't help, tell the platform team."
        )
        raise WarehouseAccessError(msg)
    return token


@asynccontextmanager
async def _connect(url: str) -> AsyncGenerator[Client]:
    # One short session per request: the token is current, and neither an
    # expired hub login nor an OpenMetadata restart leaves a dead connection.
    token = await anyio.to_thread.run_sync(openmetadata_token, abandon_on_cancel=True)
    async with (
        httpx2.AsyncClient(
            # OpenMetadata's MCP usage dashboard names the client from User-Agent.
            headers={"Authorization": f"Bearer {token}", "User-Agent": "marimo"},
            timeout=REQUEST_TIMEOUT_SECONDS,
        ) as http_client,
        # OpenMetadata 2.1 speaks the initialize handshake, so skip the probe
        # for newer protocol versions.
        Client(
            streamable_http_client(url, http_client=http_client), mode="legacy"
        ) as client,
    ):
        yield client


def build_server(url: str) -> Server:
    """Return an MCP server offering the read-only tools of the one at ``url``.

    :param url: OpenMetadata's MCP endpoint.
    :returns: The server, ready to run on a transport.
    :rtype: Server
    """
    # Kept once fetched. marimo lists the tools every 30s as a health check and
    # drops them for good after three failures, so an OpenMetadata restart would
    # otherwise cost the user the tools until they restarted marimo.
    read_only: dict[str, types.Tool] = {}

    async def list_tools(
        _context: object, _params: types.PaginatedRequestParams | None
    ) -> types.ListToolsResult:
        if not read_only:
            read_only.update(
                (tool.name, tool)
                for tool in await _first_listing(url)
                if tool.annotations and tool.annotations.read_only_hint
            )
        return types.ListToolsResult(tools=list(read_only.values()))

    async def call_tool(
        _context: object, params: types.CallToolRequestParams
    ) -> types.CallToolResult:
        if params.name not in read_only:
            return _error(f"{params.name} is not one of the read-only tools.")
        try:
            with anyio.fail_after(REQUEST_TIMEOUT_SECONDS):
                async with _connect(url) as client:
                    return await client.call_tool(params.name, params.arguments)
        # The model gets the reason, where the SDK would say only "Internal
        # server error".
        except Exception as error:  # noqa: BLE001
            return _error(_reason(error))

    return Server("openmetadata", on_list_tools=list_tools, on_call_tool=call_tool)


async def _first_listing(url: str) -> list[types.Tool]:
    deadline = anyio.current_time() + FIRST_LISTING_TIMEOUT_SECONDS
    while True:
        try:
            with anyio.fail_after(deadline - anyio.current_time()):
                async with _connect(url) as client:
                    return await _all_tools(client)
        except Exception as error:
            if anyio.current_time() + RETRY_INTERVAL_SECONDS >= deadline:
                raise MCPError(types.INTERNAL_ERROR, _reason(error)) from error
        await anyio.sleep(RETRY_INTERVAL_SECONDS)


async def _all_tools(client: Client) -> list[types.Tool]:
    listing = await client.list_tools()
    tools = list(listing.tools)
    while listing.next_cursor:
        listing = await client.list_tools(cursor=listing.next_cursor)
        tools.extend(listing.tools)
    return tools


def _reason(error: Exception) -> str:
    # The SDK's task groups wrap what went wrong in nested exception groups.
    while isinstance(error, ExceptionGroup):
        error = error.exceptions[0]
    if isinstance(error, WarehouseAccessError):
        return str(error)
    if isinstance(error, TimeoutError):
        return "OpenMetadata took too long to answer."
    if isinstance(error, MCPError):
        return f"OpenMetadata refused the request: {error}"
    # Not the exception's own text, which can quote the Authorization header.
    return f"Could not reach OpenMetadata ({type(error).__name__})."


def _error(message: str) -> types.CallToolResult:
    return types.CallToolResult(
        content=[types.TextContent(type="text", text=message)], is_error=True
    )


def serve() -> None:
    """Serve OpenMetadata's read-only tools over stdio, for marimo's assistant.

    marimo starts this itself. `OPENMETADATA_MCP_URL` names the endpoint.
    """
    url = os.environ["OPENMETADATA_MCP_URL"]
    if urllib.parse.urlsplit(url).scheme != "https":
        msg = f"OPENMETADATA_MCP_URL ({url}) must be HTTPS: it is sent your token."
        raise SystemExit(msg)

    async def run() -> None:
        server = build_server(url)
        async with stdio_server() as (read_stream, write_stream):
            await server.run(
                read_stream, write_stream, server.create_initialization_options()
            )

    anyio.run(run)
