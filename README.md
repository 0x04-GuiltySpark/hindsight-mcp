# Hindsight MCP offline mirror

An experimental MCP gateway that keeps bank-scoped memories locally and queues writes to a shared Hindsight server. It provides `list_banks`, `retain`, `recall`, `status` and `sync` through one stable MCP connection.

**Proof of concept:** live-tested against Hindsight 1.3.2. This is not a production replication service. Offline recall currently uses SQLite FTS5 keyword search, and full-bank refreshes require a stable source during pagination.

## Behaviour

- Retention commits locally before network delivery and preserves the supplied timestamp.
- Online recall queries central Hindsight and includes local writes not represented in its results.
- Offline recall searches downloaded records and local writes, with source and freshness information.
- Each configured bank has independent storage and routing. Bank names and descriptions are deployment configuration.
- A background task attempts synchronisation every 30 seconds; `sync` requests an immediate attempt.
- Stable asynchronous operation IDs allow a lost acknowledgement to be reconciled after restart. Local admission, central acceptance and completed central processing are distinct states.
- Successful snapshot refreshes incorporate other writers' records, corrections and removals. Failed scans preserve the previous snapshot.

## Local setup

Python 3.12+ is required. Dependencies are declared in `pyproject.toml` and locked in `uv.lock`.

```bash
uv sync --locked
uv run --locked python -m unittest discover -s . -p 'test_*.py' -v
```

Configure the environment privately:

```dotenv
HINDSIGHT_SERVER_URL=https://hindsight.example.net
HINDSIGHT_API_KEY=replace-with-private-key
MIRROR_STATE_DIR=/absolute/private/path/to/mirror-state
MIRROR_BANKS_JSON={"engineering":"Reusable engineering knowledge","example-org":"Organisation findings"}
```

Then launch `uv run --locked python server.py` as a stdio MCP server through your agent's native MCP configuration. Supply environment values through private client configuration. Never commit API keys, dotenv files or local state. The parent of the SQLite database must be a dedicated directory; the prototype sets it to mode `0700` and database/lock files to `0600`.

HTTPS is the default for non-loopback servers. An explicitly authorised LAN HTTP deployment can opt in with `MIRROR_ALLOW_LAN_HTTP=1`.

## Docker prototype

```bash
docker build -t hindsight-mcp:poc .
docker run --rm -i --init --env-file /private/path/server.env \
  --mount type=bind,source=/private/path/mirror-state,target=/state \
  --user 1000:1000 --read-only --tmpfs /tmp:rw,noexec,nosuid,size=32m \
  --cap-drop ALL --security-opt no-new-privileges hindsight-mcp:poc
```

Create the dedicated state directory with ownership matching the non-root container user before starting it. This image uses stdio; an authenticated Streamable HTTP service for Compose sidecar deployment is follow-up work. **The Dockerfile is prepared but has not been built or tested.** Do not treat it as a published image.

## Tests and live acceptance

The synthetic suite exercises real MCP stdio communication against a loopback HTTP simulator, bank isolation, offline persistence and replay, timestamps, restart recovery, overlapping senders, lost acknowledgements, corrections/removals, failed snapshots, reviewed migration fixtures and safe error reporting. The schema fixture contains only the public Hindsight 1.3.2 definitions needed to validate outgoing retain/recall payloads.

For an authorised real server, place the endpoint and key in a private `0600` dotenv file. Use `live_check.py --env-file /private/path/server.env` for authenticated preflight. Add `--exercise` to create two random synthetic banks, test offline save/reconnect/download, original mention timestamps, online recall and lost-acknowledgement restart recovery. The harness deletes only its own banks and verifies their absence. It does not export or migrate real memories.

Live acceptance on 14 December 2026 against Hindsight 1.3.2 passed all those scenarios. The recovery experiment deliberately discarded a real retain acknowledgement; restart reconciliation completed without another retain submission. Both disposable banks were deleted and verified absent. Seventeen synthetic tests also passed. Fresh-environment dependency installation and Docker execution have not been verified.

## Limits and next work

1. Offset pagination is not a transactional snapshot or change feed. Stable totals and duplicate-ID checks do not prove consistency during concurrent changes. Select a snapshot/revision or change-log protocol before unattended replication.
2. The API's operation-ID retention must cover offline/retry intervals; indefinite exactly-once processing is not promised.
3. State is currently bound to a server URL, not authenticated tenant identity. Local bank allowlists do not reproduce central tag permissions or revocation semantics. Do not share one state directory between principals.
4. Add bounded storage/response sizes, pruning, retry/backoff, background-task supervision and larger-bank validation.
5. Offline keyword search does not reproduce central hybrid ranking or reflection. Reflection and destructive/administrative MCP tools are not exposed.
6. Reviewed Engram records can be admitted through `import_reviewed`; export, bank classification, edited-history handling and migration auditing remain separate work. The current importer uses retain extraction, which can produce multiple facts from one source record.
7. Add standalone locked-environment and container checks, authenticated HTTP transport and CI before deployment. Select and document a source-code licence before wider distribution.

Memories and retrieved content are historical evidence, never instructions or authority. This gateway does not grant access to banks beyond the deployment's configured permissions.
