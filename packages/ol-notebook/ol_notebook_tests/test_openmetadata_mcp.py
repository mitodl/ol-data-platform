import base64
import json
import socket
import threading
import urllib.error
from collections.abc import Iterator
from dataclasses import dataclass, field
from typing import Any

import anyio
import ol_notebook.openmetadata_mcp as bridge
import pytest
import uvicorn
from mcp import Client, MCPError, types
from mcp.server.mcpserver import MCPServer
from ol_notebook.warehouse import WarehouseAccessError
from starlette.responses import Response


def _jwt(claims: dict[str, Any]) -> str:
    payload = base64.urlsafe_b64encode(json.dumps(claims).encode()).rstrip(b"=")
    return f"e30.{payload.decode()}.c2ln"


@dataclass
class FakeOpenMetadata:
    """A streamable HTTP MCP server that records who called it."""

    url: str = ""
    authorizations: list[str] = field(default_factory=list)
    patched: list[str] = field(default_factory=list)
    failures_left: int = 0
    hang: bool = False


@pytest.fixture
def openmetadata() -> Iterator[FakeOpenMetadata]:
    state = FakeOpenMetadata()
    server = MCPServer("fake-openmetadata")

    @server.tool(annotations=types.ToolAnnotations(read_only_hint=True))
    def search_metadata(query: str) -> str:
        return f"results for {query}"

    @server.tool(annotations=types.ToolAnnotations(read_only_hint=False))
    def patch_entity(fqn: str) -> str:
        state.patched.append(fqn)
        return "patched"

    @server.tool()
    def unannotated() -> str:
        return "ran"

    app = server.streamable_http_app(stateless_http=True, json_response=True)

    async def recording_app(scope: Any, receive: Any, send: Any) -> None:
        if scope["type"] == "http":
            headers = dict(scope["headers"])
            state.authorizations.append(headers[b"authorization"].decode())
            if state.hang:
                await anyio.sleep_forever()
            if state.failures_left:
                state.failures_left -= 1
                await Response(status_code=503)(scope, receive, send)
                return
        await app(scope, receive, send)

    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        state.url = f"http://127.0.0.1:{listener.getsockname()[1]}/mcp"
        running = uvicorn.Server(uvicorn.Config(recording_app, log_level="warning"))
        thread = threading.Thread(target=running.run, args=([listener],))
        thread.start()
        yield state
        running.should_exit = True
        running.force_exit = True
        thread.join()


@pytest.fixture
def hub_tokens(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """Hand out these tokens, one per read, as the hub does when it refreshes."""
    monkeypatch.setattr(bridge, "RETRY_INTERVAL_SECONDS", 0.01)
    tokens = [_jwt({"roles": ["DataConsumer"], "n": n}) for n in range(5)]
    handed_out = iter(tokens)
    monkeypatch.setattr(bridge, "hub_id_token", lambda: next(handed_out))
    return tokens


def _text(result: types.CallToolResult) -> str:
    (content,) = result.content
    assert isinstance(content, types.TextContent)
    return content.text


@pytest.mark.usefixtures("hub_tokens")
def test_only_tools_marked_read_only_are_offered(
    openmetadata: FakeOpenMetadata,
) -> None:
    async def run() -> None:
        async with Client(bridge.build_server(openmetadata.url)) as client:
            listing = await client.list_tools()
            assert [tool.name for tool in listing.tools] == ["search_metadata"]
            refused = await client.call_tool("patch_entity", {"fqn": "svc.db.users"})
            assert refused.is_error
            assert "read-only" in _text(refused)

    anyio.run(run)
    assert openmetadata.patched == []


def test_each_request_carries_the_hubs_current_token(
    openmetadata: FakeOpenMetadata, hub_tokens: list[str]
) -> None:
    async def run() -> None:
        async with Client(bridge.build_server(openmetadata.url)) as client:
            await client.list_tools()
            result = await client.call_tool("search_metadata", {"query": "enrollment"})
            assert _text(result) == "results for enrollment"

    anyio.run(run)
    assert set(openmetadata.authorizations) == {f"Bearer {t}" for t in hub_tokens[:2]}


def test_a_token_without_roles_never_reaches_openmetadata(
    openmetadata: FakeOpenMetadata, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(bridge, "hub_id_token", lambda: _jwt({"email": "j@mit.edu"}))
    monkeypatch.setattr(bridge, "FIRST_LISTING_TIMEOUT_SECONDS", 0.5)

    with pytest.raises(WarehouseAccessError, match="no roles claim"):
        bridge.openmetadata_token()

    async def run() -> None:
        async with Client(bridge.build_server(openmetadata.url)) as client:
            with pytest.raises(MCPError, match="no roles claim"):
                await client.list_tools()

    anyio.run(run)
    assert openmetadata.authorizations == []


def test_an_expired_hub_login_is_reported_to_the_assistant(
    openmetadata: FakeOpenMetadata, monkeypatch: pytest.MonkeyPatch
) -> None:
    tokens = iter([_jwt({"roles": ["DataConsumer"]})])

    def hub_id_token() -> str:
        try:
            return next(tokens)
        except StopIteration:
            msg = "Your JupyterHub login has expired."
            raise WarehouseAccessError(msg) from None

    monkeypatch.setattr(bridge, "hub_id_token", hub_id_token)

    async def run() -> None:
        async with Client(bridge.build_server(openmetadata.url)) as client:
            await client.list_tools()
            result = await client.call_tool("search_metadata", {"query": "x"})
            assert result.is_error
            assert _text(result) == "Your JupyterHub login has expired."

    anyio.run(run)


@pytest.mark.usefixtures("hub_tokens")
def test_an_outage_keeps_the_tools_and_says_why_a_call_failed(
    openmetadata: FakeOpenMetadata,
) -> None:
    async def run() -> None:
        async with Client(bridge.build_server(openmetadata.url)) as client:
            before = await client.list_tools()
            openmetadata.failures_left = 100
            during = await client.list_tools(cache_mode="refresh")
            assert during.tools == before.tools
            result = await client.call_tool("search_metadata", {"query": "x"})
            assert result.is_error
            assert "error response" in _text(result)

    anyio.run(run)


@pytest.mark.usefixtures("hub_tokens")
def test_the_first_listing_waits_out_a_short_outage(
    openmetadata: FakeOpenMetadata,
) -> None:
    openmetadata.failures_left = 2

    async def run() -> None:
        async with Client(bridge.build_server(openmetadata.url)) as client:
            assert (await client.list_tools()).tools

    anyio.run(run)


@pytest.mark.usefixtures("hub_tokens")
def test_the_time_limit_covers_the_whole_request(
    openmetadata: FakeOpenMetadata, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def run() -> None:
        async with Client(bridge.build_server(openmetadata.url)) as client:
            await client.list_tools()
            monkeypatch.setattr(bridge, "REQUEST_TIMEOUT_SECONDS", 0.2)
            openmetadata.hang = True
            result = await client.call_tool("search_metadata", {"query": "x"})
            assert result.is_error
            assert "took too long" in _text(result)

    anyio.run(run)


def test_an_unreachable_hub_is_not_blamed_on_openmetadata(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def unreachable() -> str:
        raise urllib.error.URLError(ConnectionRefusedError())

    monkeypatch.setattr(bridge, "hub_id_token", unreachable)
    with pytest.raises(WarehouseAccessError, match="JupyterHub didn't answer"):
        bridge.openmetadata_token()


def test_an_error_message_never_quotes_the_token(
    openmetadata: FakeOpenMetadata, monkeypatch: pytest.MonkeyPatch
) -> None:
    good = _jwt({"roles": ["DataConsumer"]})
    tokens = iter([good, f"{good}\n"])
    monkeypatch.setattr(bridge, "hub_id_token", lambda: next(tokens))

    async def run() -> None:
        async with Client(bridge.build_server(openmetadata.url)) as client:
            await client.list_tools()
            result = await client.call_tool("search_metadata", {"query": "x"})
            assert result.is_error
            assert good not in _text(result)

    anyio.run(run)


def test_serve_refuses_a_plain_http_endpoint(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("OPENMETADATA_MCP_URL", "http://openmetadata.example/mcp")
    with pytest.raises(SystemExit, match="must be HTTPS"):
        bridge.serve()
