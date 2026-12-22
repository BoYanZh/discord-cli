from __future__ import annotations

import asyncio
import json
from contextlib import asynccontextmanager

import httpx

from discord_cli.client import delete_message, edit_message, get_client, send_message


@asynccontextmanager
async def _mock_client(handler):
    transport = httpx.MockTransport(handler)
    async with httpx.AsyncClient(base_url="https://discord.com/api/v10", transport=transport) as c:
        yield c


def _msg_response(content: str, *, msg_id: str = "555", reply_to: str | None = None):
    payload = {
        "id": msg_id,
        "author": {"id": "u-me", "global_name": "Me"},
        "timestamp": "2026-03-10T04:00:00+00:00",
        "content": content,
    }
    if reply_to:
        payload["message_reference"] = {"message_id": reply_to}
    return httpx.Response(200, json=payload)


def test_send_message_posts_json_and_reply_reference():
    seen = {}

    def handler(request: httpx.Request) -> httpx.Response:
        seen["method"] = request.method
        seen["path"] = request.url.path
        seen["body"] = json.loads(request.content)
        return _msg_response("hello", reply_to="100")

    async def run():
        async with _mock_client(handler) as client:
            return await send_message(client, "c-1", "hello", reply_to="100")

    msg = asyncio.run(run())
    assert seen["method"] == "POST"
    assert seen["path"] == "/api/v10/channels/c-1/messages"
    assert seen["body"] == {"content": "hello", "message_reference": {"message_id": "100"}}
    assert msg["reply_to_msg_id"] == "100"


def test_send_message_with_file_uses_multipart(tmp_path):
    image = tmp_path / "pic.png"
    image.write_bytes(b"\x89PNG\r\n\x1a\nFAKEDATA")
    seen = {}

    def handler(request: httpx.Request) -> httpx.Response:
        seen["content_type"] = request.headers.get("content-type", "")
        seen["body"] = request.content
        return _msg_response("look")

    async def run():
        async with _mock_client(handler) as client:
            return await send_message(client, "c-1", "look", files=[image], reply_to="42")

    msg = asyncio.run(run())
    assert seen["content_type"].startswith("multipart/form-data")
    assert b"payload_json" in seen["body"]
    assert b"message_reference" in seen["body"]
    assert b"pic.png" in seen["body"]
    assert msg["content"] == "look"


def test_edit_and_delete_message():
    seen = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append((request.method, request.url.path))
        if request.method == "PATCH":
            return _msg_response("edited")
        return httpx.Response(204)

    async def run():
        async with _mock_client(handler) as client:
            edited = await edit_message(client, "c-1", "555", "edited")
            deleted = await delete_message(client, "c-1", "555")
            return edited, deleted

    edited, deleted = asyncio.run(run())
    assert edited["content"] == "edited"
    assert deleted is None
    assert seen == [
        ("PATCH", "/api/v10/channels/c-1/messages/555"),
        ("DELETE", "/api/v10/channels/c-1/messages/555"),
    ]


def test_get_client_omits_default_content_type(monkeypatch):
    monkeypatch.setenv("DISCORD_TOKEN", "test-token")

    async def run():
        async with get_client() as client:
            return client.headers.get("content-type")

    assert asyncio.run(run()) is None
