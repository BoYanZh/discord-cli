# Structured Output Schema

`discord-cli` uses a shared agent-friendly envelope for machine-readable output.

## Success

```yaml
ok: true
schema_version: "1"
data: ...
```

## Error

```yaml
ok: false
schema_version: "1"
error:
  code: channel_resolution_error
  message: Channel 'gen' matches multiple local channels.
```

## Notes

- `--yaml` and `--json` both use this envelope
- non-TTY stdout defaults to YAML
- query commands return arrays or dicts under `data`
- `status` returns `data.authenticated` plus `data.user`
- `whoami` returns `data.user`
- `dc download` returns `data.downloaded`, `data.path`, `data.channel`, and `data.msg_id`
- `dc send` returns `data.sent`, `dc edit` returns `data.edited`, `dc delete` returns `data.deleted`, `data.channel_id`, `data.msg_id`, and `data.local_rows_removed` (`--dry-run` returns `data.dry_run: true`)
- `export -f json|yaml` expands `raw_json` from a JSON string into an object when present, and preserves `reply_to_msg_id`
