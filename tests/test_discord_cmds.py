from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from datetime import datetime, timezone

from click.testing import CliRunner

from discord_cli.cli import discord_cmds
from discord_cli.cli.main import cli
from discord_cli.db import MessageDB


def test_tail_fetch_once_enriches_and_stores_messages(tmp_path, monkeypatch):
    monkeypatch.setenv("DB_PATH", str(tmp_path / "messages.db"))

    async def fake_fetch_messages(client, channel_id, *, limit, after=None, before=None):
        assert channel_id == "c-1"
        assert after == "100"
        assert limit == 10
        return [
            {
                "msg_id": "101",
                "channel_id": "c-1",
                "sender_id": "u-1",
                "sender_name": "Alice",
                "content": "hello live",
                "timestamp": datetime(2026, 3, 10, 4, 0, tzinfo=timezone.utc),
            }
        ]

    monkeypatch.setattr(discord_cmds, "fetch_messages", fake_fetch_messages)

    with MessageDB() as db:
        messages, last_id, inserted = asyncio.run(
            discord_cmds._tail_fetch_once(
                object(),
                db,
                "c-1",
                after="100",
                fetch_limit=10,
                context={"channel_name": "general", "guild_name": "Dev", "guild_id": "g-1"},
                store=True,
            )
        )
        stored = db.get_latest(channel_id="c-1", limit=10)

    assert [m["msg_id"] for m in messages] == ["101"]
    assert last_id == "101"
    assert inserted == 1
    assert stored[0]["channel_name"] == "general"
    assert stored[0]["guild_name"] == "Dev"


def test_dc_tail_once_prints_snapshot(seeded_db: MessageDB, monkeypatch):
    class FakeResponse:
        status_code = 200

        @staticmethod
        def json():
            return {"id": "c-general", "name": "general", "guild_id": "g-1"}

    class FakeClient:
        async def get(self, path):
            if path == "/channels/c-general":
                return FakeResponse()
            raise AssertionError(path)

    @asynccontextmanager
    async def fake_get_client():
        yield FakeClient()

    async def fake_get_guild_info(client, guild_id):
        assert guild_id == "g-1"
        return {"id": "g-1", "name": "Dev"}

    async def fake_fetch_messages(client, channel_id, *, limit, after=None, before=None):
        assert channel_id == "c-general"
        assert limit == 2
        return [
            {
                "msg_id": "201",
                "channel_id": "c-general",
                "sender_id": "u-1",
                "sender_name": "Alice",
                "content": "live one",
                "timestamp": datetime(2026, 3, 10, 5, 0, tzinfo=timezone.utc),
            },
            {
                "msg_id": "202",
                "channel_id": "c-general",
                "sender_id": "u-2",
                "sender_name": "Bob",
                "content": "live two",
                "timestamp": datetime(2026, 3, 10, 5, 1, tzinfo=timezone.utc),
            },
        ]

    monkeypatch.setattr(discord_cmds, "get_client", fake_get_client)
    monkeypatch.setattr(discord_cmds, "get_guild_info", fake_get_guild_info)
    monkeypatch.setattr(discord_cmds, "fetch_messages", fake_fetch_messages)

    runner = CliRunner()
    result = runner.invoke(cli, ["dc", "tail", "c-general", "--once", "-n", "2", "--no-store"])

    assert result.exit_code == 0
    assert "live one" in result.output
    assert "live two" in result.output
    assert "Watching" not in result.output


def test_dc_sync_all_discovers_channels_from_api(tmp_path, monkeypatch):
    monkeypatch.setenv("DB_PATH", str(tmp_path / "messages.db"))

    class FakeClient:
        pass

    @asynccontextmanager
    async def fake_get_client():
        yield FakeClient()

    async def fake_list_guilds(client):
        assert isinstance(client, FakeClient)
        return [{"id": "g-1", "name": "Dev", "owner": False}]

    async def fake_list_channels(client, guild_id):
        assert guild_id == "g-1"
        return [{"id": "c-1", "name": "general", "type": 0, "position": 1}]

    async def fake_fetch_messages(client, channel_id, *, limit, after=None, before=None):
        assert channel_id == "c-1"
        assert after is None
        return [
            {
                "msg_id": "101",
                "channel_id": "c-1",
                "sender_id": "u-1",
                "sender_name": "Alice",
                "content": "bootstrapped",
                "timestamp": datetime(2026, 3, 10, 5, 0, tzinfo=timezone.utc),
            }
        ]

    monkeypatch.setattr(discord_cmds, "get_client", fake_get_client)
    monkeypatch.setattr(discord_cmds, "list_guilds", fake_list_guilds)
    monkeypatch.setattr(discord_cmds, "list_channels", fake_list_channels)
    monkeypatch.setattr(discord_cmds, "fetch_messages", fake_fetch_messages)

    runner = CliRunner()
    result = runner.invoke(cli, ["dc", "sync-all", "-n", "50"])

    assert result.exit_code == 0
    assert "Discovered 1 channels across 1 guilds" in result.output
    assert "+1" in result.output

    with MessageDB() as db:
        stored = db.get_latest(channel_id="c-1", limit=10)

    assert [msg["msg_id"] for msg in stored] == ["101"]
    assert stored[0]["guild_id"] == "g-1"
    assert stored[0]["guild_name"] == "Dev"
    assert stored[0]["channel_name"] == "general"


def test_dc_sync_all_skips_unchanged_and_handles_same_channel_names(tmp_path, monkeypatch):
    monkeypatch.setenv("DB_PATH", str(tmp_path / "messages.db"))

    with MessageDB() as db:
        db.insert_batch(
            [
                {
                    "msg_id": "500",
                    "channel_id": "c-1",
                    "channel_name": "general",
                    "guild_id": "g-1",
                    "guild_name": "Alpha",
                    "content": "latest",
                    "timestamp": datetime(2026, 3, 10, 5, 0, tzinfo=timezone.utc),
                }
            ]
        )

    @asynccontextmanager
    async def fake_get_client():
        yield object()

    async def fake_list_guilds(client):
        return [
            {"id": "g-1", "name": "Alpha", "owner": False},
            {"id": "g-2", "name": "Beta", "owner": False},
        ]

    async def fake_list_channels(client, guild_id):
        if guild_id == "g-1":
            return [{"id": "c-1", "name": "general", "type": 0, "last_message_id": "500"}]
        return [{"id": "c-2", "name": "general", "type": 0, "last_message_id": "900"}]

    fetched: list[str] = []

    async def fake_fetch_messages(client, channel_id, *, limit, after=None, before=None):
        fetched.append(channel_id)
        return [
            {
                "msg_id": "900",
                "channel_id": channel_id,
                "sender_id": "u-2",
                "sender_name": "Bob",
                "content": "beta msg",
                "timestamp": datetime(2026, 3, 10, 6, 0, tzinfo=timezone.utc),
            }
        ]

    monkeypatch.setattr(discord_cmds, "get_client", fake_get_client)
    monkeypatch.setattr(discord_cmds, "list_guilds", fake_list_guilds)
    monkeypatch.setattr(discord_cmds, "list_channels", fake_list_channels)
    monkeypatch.setattr(discord_cmds, "fetch_messages", fake_fetch_messages)

    runner = CliRunner()
    result = runner.invoke(cli, ["dc", "sync-all", "-n", "50"])
    assert result.exit_code == 0
    assert fetched == ["c-2"]
    assert "unchanged" in result.output

    with MessageDB() as db:
        row = db.get_latest(channel_id="c-2", limit=1)[0]
        assert row["guild_id"] == "g-2"
        assert row["guild_name"] == "Beta"


def test_parse_message_extracts_sticker_reply_and_raw_json():
    from discord_cli.client import _parse_message

    parsed = _parse_message(
        {
            "id": "1002",
            "author": {"id": "u-1", "global_name": "Alice"},
            "timestamp": "2026-03-10T01:00:00+00:00",
            "content": "hello",
            "message_reference": {"message_id": "1001"},
            "sticker_items": [{"id": "s-1", "name": "wave", "format_type": 1}],
            "attachments": [
                {
                    "id": "a-1",
                    "filename": "pic.png",
                    "content_type": "image/png",
                    "size": 123,
                    "url": "https://cdn.example/pic.png",
                }
            ],
        },
        "c-1",
    )
    assert "[attachment: pic.png]" in parsed["content"]
    assert "[sticker: wave]" in parsed["content"]
    assert parsed["reply_to_msg_id"] == "1001"
    assert parsed["raw_json"]["attachments"][0]["url"] == "https://cdn.example/pic.png"
    assert parsed["raw_json"]["stickers"][0]["name"] == "wave"


def test_dc_dms_lists_and_caches_dm_metadata(tmp_path, monkeypatch):
    monkeypatch.setenv("DB_PATH", str(tmp_path / "messages.db"))

    @asynccontextmanager
    async def fake_get_client():
        yield object()

    async def fake_list_dms(client):
        return [
            {
                "id": "dm-1",
                "name": "Alice",
                "type": "dm",
                "recipients": [{"id": "u-1", "username": "alice", "global_name": "Alice"}],
                "last_message_id": "777",
            }
        ]

    monkeypatch.setattr(discord_cmds, "get_client", fake_get_client)
    monkeypatch.setattr(discord_cmds, "list_dms", fake_list_dms)

    runner = CliRunner()
    result = runner.invoke(cli, ["dc", "dms", "--yaml"])
    assert result.exit_code == 0
    assert "Alice" in result.output
    assert "dm-1" in result.output


def test_dc_download_yaml(tmp_path, monkeypatch):
    monkeypatch.setenv("DB_PATH", str(tmp_path / "messages.db"))
    out = tmp_path / "pic.png"

    @asynccontextmanager
    async def fake_get_client():
        yield object()

    async def fake_download(client, channel_id, msg_id, *, output_path=None, index=0):
        assert channel_id == "c-1"
        assert msg_id == "101"
        return out

    monkeypatch.setattr(discord_cmds, "get_client", fake_get_client)
    monkeypatch.setattr(discord_cmds, "download_attachment", fake_download)

    runner = CliRunner()
    result = runner.invoke(cli, ["dc", "download", "c-1", "101", "-o", str(out), "--yaml"])
    assert result.exit_code == 0
    assert "downloaded: true" in result.output


def test_dc_send_edit_delete_and_guards(tmp_path, monkeypatch):
    monkeypatch.setenv("DB_PATH", str(tmp_path / "messages.db"))
    with MessageDB() as db:
        db.insert_batch(
            [
                {
                    "msg_id": "10",
                    "channel_id": "1234567890",
                    "channel_name": "general",
                    "guild_id": "g-1",
                    "guild_name": "Alpha",
                    "sender_id": "u-me",
                    "sender_name": "Me",
                    "content": "seed",
                    "timestamp": datetime(2026, 3, 10, 4, 0, tzinfo=timezone.utc),
                },
                {
                    "msg_id": "11",
                    "channel_id": "9999999999",
                    "channel_name": "general",
                    "guild_id": "g-2",
                    "guild_name": "Beta",
                    "sender_id": "u-me",
                    "sender_name": "Me",
                    "content": "seed2",
                    "timestamp": datetime(2026, 3, 10, 4, 1, tzinfo=timezone.utc),
                },
            ]
        )

    @asynccontextmanager
    async def fake_get_client():
        yield object()

    async def fake_send(client, channel_id, content, *, files=None, reply_to=None):
        assert channel_id == "1234567890"
        assert content == "hello"
        assert reply_to == "10"
        return {
            "msg_id": "555",
            "channel_id": channel_id,
            "sender_id": "u-me",
            "sender_name": "Me",
            "content": content,
            "reply_to_msg_id": reply_to,
            "timestamp": datetime(2026, 3, 10, 5, 0, tzinfo=timezone.utc),
        }

    async def fake_edit(client, channel_id, message_id, content):
        return {
            "msg_id": message_id,
            "channel_id": channel_id,
            "sender_id": "u-me",
            "sender_name": "Me",
            "content": content,
            "timestamp": datetime(2026, 3, 10, 5, 1, tzinfo=timezone.utc),
        }

    async def fake_delete(client, channel_id, message_id):
        return None

    monkeypatch.setattr(discord_cmds, "get_client", fake_get_client)
    monkeypatch.setattr(discord_cmds, "send_message", fake_send)
    monkeypatch.setattr(discord_cmds, "edit_message", fake_edit)
    monkeypatch.setattr(discord_cmds, "delete_message", fake_delete)

    runner = CliRunner()

    # Refuses non-interactive write without --yes
    no_yes = runner.invoke(cli, ["dc", "send", "Alpha > #general", "hello", "--yaml"])
    assert no_yes.exit_code == 1
    assert "confirmation_required" in no_yes.output

    # Refuses ambiguous channel name
    amb = runner.invoke(cli, ["dc", "send", "general", "hello", "--yes", "--yaml"])
    assert amb.exit_code == 1
    assert "channel_resolution_error" in amb.output

    # Refuses channel blocked by allowlist
    monkeypatch.setenv("DISCORD_ALLOW_WRITE_CHANNELS", "1234567890")
    blocked = runner.invoke(cli, ["dc", "send", "Beta > #general", "hello", "--yes", "--yaml"])
    assert blocked.exit_code == 1
    assert "write_not_allowed" in blocked.output

    # Dry run does not hit API
    dry = runner.invoke(
        cli, ["dc", "send", "Alpha > #general", "preview", "-r", "10", "--dry-run", "--yaml"]
    )
    assert dry.exit_code == 0
    assert "dry_run: true" in dry.output

    # Empty message rejected
    empty = runner.invoke(cli, ["dc", "send", "Alpha > #general", "--yes", "--yaml"])
    assert empty.exit_code == 1
    assert "empty_message" in empty.output

    # Send -> edit -> delete keeps local DB in sync
    sent = runner.invoke(
        cli, ["dc", "send", "Alpha > #general", "hello", "-r", "10", "--yes", "--yaml"]
    )
    assert sent.exit_code == 0
    assert "555" in sent.output

    edited = runner.invoke(
        cli, ["dc", "edit", "Alpha > #general", "555", "updated", "--yes", "--yaml"]
    )
    assert edited.exit_code == 0
    with MessageDB() as db:
        rows = [r for r in db.get_latest(channel_id="1234567890", limit=10) if r["msg_id"] == "555"]
        assert rows[0]["content"] == "updated"

    deleted = runner.invoke(cli, ["dc", "delete", "Alpha > #general", "555", "--yes", "--yaml"])
    assert deleted.exit_code == 0
    with MessageDB() as db:
        rows = [r for r in db.get_latest(channel_id="1234567890", limit=10) if r["msg_id"] == "555"]
        assert rows == []
