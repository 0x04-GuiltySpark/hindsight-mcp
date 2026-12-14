"""Experimental multi-bank offline memory mirror; no production integrations."""

import asyncio
import fcntl
import json
import re
import sqlite3
from contextlib import closing
from datetime import UTC, datetime
from pathlib import Path
from urllib.parse import urlsplit
from uuid import NAMESPACE_URL, uuid4, uuid5

import httpx


def utc_time(value: str) -> str:
    if not isinstance(value, str):
        raise ValueError("Timestamp must be an ISO 8601 string")
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        raise ValueError("Timestamp requires an explicit UTC offset")
    return parsed.astimezone(UTC).isoformat()


class RemoteError(Exception):
    """Safe diagnostic containing no server payload or credentials."""


class UncertainWrite(RemoteError):
    """A request may have been applied; blind replay could duplicate processing."""


class Hindsight:
    def __init__(self, url: str, key: str, transport=None, allow_lan_http: bool = False):
        parsed = urlsplit(url)
        if (
            parsed.scheme not in {"https", "http"}
            or not parsed.hostname
            or parsed.username
            or parsed.password
            or parsed.query
            or parsed.fragment
        ):
            raise ValueError("Expected a credential-free HTTP(S) base URL")
        if (
            parsed.scheme == "http"
            and parsed.hostname not in {"localhost", "127.0.0.1"}
            and not allow_lan_http
        ):
            raise ValueError("Remote credentials require HTTPS")
        self.identity = url.rstrip("/")
        self.client = httpx.AsyncClient(
            base_url=self.identity + "/",
            headers={"Authorization": "Bearer " + key},
            timeout=httpx.Timeout(10, connect=1),
            follow_redirects=False,
            trust_env=False,
            transport=transport,
        )

    async def request(self, method: str, path: str, payload=None):
        mutating = method != "GET" and not path.endswith("/memories/recall")
        try:
            response = await self.client.request(method, path, json=payload)
        except (httpx.ConnectError, httpx.ConnectTimeout) as exc:
            raise RemoteError("unreachable") from exc
        except httpx.TransportError as exc:
            if mutating:
                raise UncertainWrite("write_outcome_unknown") from exc
            raise RemoteError("read_failed") from exc
        if response.status_code >= 500 and mutating:
            raise UncertainWrite("write_outcome_unknown")
        if not 200 <= response.status_code < 300:
            raise RemoteError(f"http_{response.status_code}")
        try:
            return response.json()
        except ValueError as exc:
            if mutating:
                raise UncertainWrite("write_response_invalid") from exc
            raise RemoteError("invalid_json") from exc

    async def retain(self, item: dict):
        operation_id = self.operation_id(item)
        reply = await self.request(
            "POST",
            f"v1/default/banks/{item['bank_id']}/memories",
            {
                "items": [
                    {
                        "content": item["content"],
                        "timestamp": item["mentioned_at"],
                        "context": item["context"],
                        "document_id": item["document_id"],
                        "metadata": json.loads(item["metadata"]),
                    }
                ],
                "async": True,
                "operation_id": operation_id,
            },
        )
        if not isinstance(reply, dict) or reply.get("success") is not True:
            raise UncertainWrite("write_not_confirmed")
        if reply.get("async") is not True or reply.get("operation_id") != operation_id:
            raise UncertainWrite("operation_not_confirmed")

    def operation_id(self, item: dict) -> str:
        return str(
            uuid5(NAMESPACE_URL, self.identity + "/" + item["bank_id"] + "/" + item["document_id"])
        )

    async def operation_state(self, item: dict) -> str:
        try:
            reply = await self.request(
                "GET", f"v1/default/banks/{item['bank_id']}/operations/{self.operation_id(item)}"
            )
        except RemoteError as exc:
            if str(exc) == "http_404":
                return "not_found"
            raise
        if (
            not isinstance(reply, dict)
            or reply.get("operation_id") != self.operation_id(item)
            or reply.get("status")
            not in {
                "pending",
                "processing",
                "completed",
                "failed",
                "cancelled",
                "not_found",
            }
        ):
            raise RemoteError("invalid_operation_state")
        return reply["status"]

    async def snapshot(self, bank_id: str) -> list[dict]:
        """Full scan only; offset paging is not a transactional change feed."""
        rows = []
        ids = set()
        total = None
        for offset in range(0, 10000, 100):
            reply = await self.request(
                "GET",
                f"v1/default/banks/{bank_id}/memories/list?limit=100&offset={offset}&state=valid",
            )
            if not isinstance(reply, dict) or not isinstance(reply.get("items"), list):
                raise RemoteError("invalid_snapshot")
            count = reply.get("total")
            if type(count) is not int or count < 0:
                raise RemoteError("missing_snapshot_total")
            if total is not None and total != count:
                raise RemoteError("snapshot_changed_during_scan")
            total = count
            for item in reply["items"]:
                if (
                    not isinstance(item, dict)
                    or not isinstance(item.get("id"), str)
                    or not isinstance(item.get("text"), str)
                    or item["id"] in ids
                ):
                    raise RemoteError("invalid_snapshot_item")
                ids.add(item["id"])
                rows.append(item)
            if len(rows) == total:
                return rows
            if not reply["items"] or len(rows) > total:
                raise RemoteError("incomplete_snapshot")
        raise RemoteError("snapshot_limit_exceeded")

    async def recall(self, bank_id: str, query: str, limit: int):
        reply = await self.request(
            "POST",
            f"v1/default/banks/{bank_id}/memories/recall",
            {"query": query, "budget": "low", "max_tokens": min(4096, limit * 200)},
        )
        if not isinstance(reply, dict) or not isinstance(reply.get("results"), list):
            raise RemoteError("invalid_recall")
        return reply["results"][:limit]


class Mirror:
    def __init__(self, path: Path, banks: dict[str, str], remote: Hindsight):
        if not banks or any(not re.fullmatch(r"[a-z0-9][a-z0-9_-]{0,63}", b) for b in banks):
            raise ValueError("Configure an explicit bank allowlist")
        path.parent.mkdir(parents=True, mode=0o700, exist_ok=True)
        path.parent.chmod(0o700)
        self.path, self.banks, self.remote = path, banks, remote
        self.lock = asyncio.Lock()
        with closing(self.connect()) as db, db:
            db.executescript("""
                CREATE TABLE IF NOT EXISTS settings (key TEXT PRIMARY KEY, value TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS writes (
                    id TEXT PRIMARY KEY, bank_id TEXT NOT NULL, content TEXT NOT NULL,
                    mentioned_at TEXT NOT NULL, context TEXT NOT NULL, metadata TEXT NOT NULL,
                    document_id TEXT NOT NULL, state TEXT NOT NULL DEFAULT 'pending',
                    error TEXT, mirrored INTEGER NOT NULL DEFAULT 0
                );
                CREATE TABLE IF NOT EXISTS memories (
                    bank_id TEXT NOT NULL, id TEXT NOT NULL, text TEXT NOT NULL,
                    mentioned_at TEXT, document_id TEXT, payload TEXT NOT NULL,
                    PRIMARY KEY(bank_id,id)
                );
                CREATE VIRTUAL TABLE IF NOT EXISTS search USING fts5(bank_id UNINDEXED,id UNINDEXED,text);
                CREATE TABLE IF NOT EXISTS freshness (bank_id TEXT PRIMARY KEY, pulled_at TEXT);
            """)
            identity = db.execute("SELECT value FROM settings WHERE key='remote'").fetchone()
            if identity and identity[0] != remote.identity:
                raise ValueError(
                    "Database belongs to another remote; use a separate state directory"
                )
            db.execute("INSERT OR IGNORE INTO settings VALUES ('remote',?)", (remote.identity,))
        path.chmod(0o600)

    def connect(self):
        db = sqlite3.connect(self.path, timeout=5)
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA synchronous=FULL")
        return db

    def bank(self, bank_id: str):
        if bank_id not in self.banks:
            raise ValueError("Bank is not in the configured allowlist")

    def retain(
        self,
        bank_id: str,
        content: str,
        timestamp: str,
        operation_id: str = "",
        context: str = "",
        metadata: dict | None = None,
    ):
        self.bank(bank_id)
        if not content.strip() or len(content.encode()) > 50000:
            raise ValueError("Content must contain 1–50000 UTF-8 bytes")
        identifier = operation_id or str(uuid4())
        if not re.fullmatch(r"[A-Za-z0-9_-]{1,128}", identifier):
            raise ValueError("Invalid operation ID")
        date = utc_time(timestamp)
        if metadata is not None and any(
            not isinstance(k, str) or not isinstance(v, str) for k, v in metadata.items()
        ):
            raise ValueError("Hindsight metadata must contain string keys and values")
        encoded = json.dumps(metadata or {}, sort_keys=True)
        if len(encoded.encode()) > 16000 or len(context) > 1000:
            raise ValueError("Metadata/context limit exceeded")
        values = (identifier, bank_id, content, date, context, encoded, "mirror-" + identifier)
        with closing(self.connect()) as db, db:
            existing = db.execute("SELECT * FROM writes WHERE id=?", (identifier,)).fetchone()
            if existing:
                if tuple(existing)[:7] != values:
                    raise ValueError("Operation ID already belongs to a different payload")
            else:
                pending = db.execute(
                    "SELECT count(*) FROM writes WHERE state!='delivered'"
                ).fetchone()[0]
                if pending >= 1000:
                    raise ValueError("Outbox is full; existing records preserved")
                db.execute(
                    "INSERT INTO writes (id,bank_id,content,mentioned_at,context,metadata,document_id) VALUES (?,?,?,?,?,?,?)",
                    values,
                )
        return {
            "operation_id": identifier,
            "bank_id": bank_id,
            "saved_locally": True,
            "central_status": existing["state"] if existing else "pending",
            "mentioned_at": date,
        }

    def list_banks(self):
        with closing(self.connect()) as db:
            freshness = dict(db.execute("SELECT bank_id,pulled_at FROM freshness"))
            return [
                {
                    "bank_id": bank,
                    "description": description,
                    "last_snapshot_at": freshness.get(bank),
                    "local_count": db.execute(
                        "SELECT count(*) FROM memories WHERE bank_id=?", (bank,)
                    ).fetchone()[0],
                }
                for bank, description in self.banks.items()
            ]

    def status(self):
        with closing(self.connect()) as db:
            counts = dict(db.execute("SELECT state,count(*) FROM writes GROUP BY state"))
        return {
            "writes": counts,
            "banks": self.list_banks(),
            "guarantee": "local durability; central processing requires delivery confirmation",
        }

    def local_recall(self, bank_id: str, query: str, limit: int):
        self.bank(bank_id)
        tokens = re.findall(r"\w+", query, flags=re.UNICODE)
        expression = " OR ".join('"' + token + '"' for token in tokens)
        if not expression:
            return []
        with closing(self.connect()) as db:
            remote = [
                json.loads(row[0]) | {"source": "mirror"}
                for row in db.execute(
                    "SELECT m.payload FROM search s JOIN memories m ON m.bank_id=s.bank_id AND m.id=s.id "
                    "WHERE search MATCH ? AND s.bank_id=? ORDER BY rank LIMIT ?",
                    (expression, bank_id, limit),
                )
            ]
            pending = []
            for row in db.execute(
                "SELECT * FROM writes WHERE bank_id=? AND mirrored=0", (bank_id,)
            ):
                if any(token.casefold() in row["content"].casefold() for token in tokens):
                    pending.append(
                        {
                            "id": row["id"],
                            "text": row["content"],
                            "mentioned_at": row["mentioned_at"],
                            "source": "local_write",
                            "central_status": row["state"],
                            "document_id": row["document_id"],
                        }
                    )
        return (pending + remote)[:limit]

    async def recall(self, bank_id: str, query: str, limit: int = 5):
        self.bank(bank_id)
        if not query.strip() or len(query) > 512 or not 1 <= limit <= 20:
            raise ValueError("Query/limit outside bounds")
        local = self.local_recall(bank_id, query, limit)
        try:
            result = await self.remote.recall(bank_id, query, limit)
            pending = [row for row in local if row["source"] == "local_write"]
            documents = {row.get("document_id") for row in result if isinstance(row, dict)}
            combined = [row for row in pending if row["document_id"] not in documents]
            combined.extend(row | {"source": "central"} for row in result)
            return {
                "mode": "online",
                "results": combined[:limit],
                "search": "central_plus_local_writes",
            }
        except RemoteError as exc:
            return {
                "mode": "offline_or_unavailable",
                "results": local,
                "reason": str(exc),
                "search": "local_keyword",
                "banks": self.list_banks(),
            }

    def apply_snapshot(self, bank_id: str, records: list[dict]):
        with closing(self.connect()) as db, db:
            db.execute("DELETE FROM memories WHERE bank_id=?", (bank_id,))
            db.execute("DELETE FROM search WHERE bank_id=?", (bank_id,))
            for item in records:
                date = item.get("mentioned_at")
                if date is not None:
                    date = utc_time(date)
                db.execute(
                    "INSERT INTO memories VALUES (?,?,?,?,?,?)",
                    (
                        bank_id,
                        item["id"],
                        item["text"],
                        date,
                        item.get("document_id"),
                        json.dumps(item),
                    ),
                )
                db.execute("INSERT INTO search VALUES (?,?,?)", (bank_id, item["id"], item["text"]))
                db.execute(
                    "UPDATE writes SET mirrored=1 WHERE bank_id=? AND document_id=? AND state='delivered'",
                    (bank_id, item.get("document_id")),
                )
            db.execute(
                "INSERT OR REPLACE INTO freshness VALUES (?,?)",
                (bank_id, datetime.now(UTC).isoformat()),
            )

    async def sync(self):
        async with self.lock:
            # The OS releases this lock on process death; interrupted writes retain stable IDs.
            with self.path.with_suffix(".lock").open("a") as lock:
                self.path.with_suffix(".lock").chmod(0o600)
                try:
                    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError:
                    return {"status": "busy"}
                return await self._sync_locked()

    async def _sync_locked(self):
        delivered = 0
        with closing(self.connect()) as db:
            queued = [
                dict(row)
                for row in db.execute(
                    "SELECT * FROM writes WHERE state IN ('pending','accepted','uncertain','sending') ORDER BY rowid"
                )
            ]
        error = None
        for item in queued:
            # A disabled bank must never be sent after a configuration change.
            if item["bank_id"] not in self.banks:
                continue
            with closing(self.connect()) as db, db:
                db.execute("UPDATE writes SET state='sending' WHERE id=?", (item["id"],))
            try:
                remote_state = await self.remote.operation_state(item)
                if remote_state == "not_found":
                    await self.remote.retain(item)
                    remote_state = await self.remote.operation_state(item)
                if remote_state == "completed":
                    state = "delivered"
                    delivered += 1
                elif remote_state in {"failed", "cancelled"}:
                    state, error = "failed", "central_operation_" + remote_state
                else:
                    state = "accepted"
            except UncertainWrite as exc:
                state, error = "uncertain", str(exc)
            except RemoteError as exc:
                state, error = "pending", str(exc)
            with closing(self.connect()) as db, db:
                db.execute(
                    "UPDATE writes SET state=?,error=? WHERE id=?", (state, error, item["id"])
                )
            if error:
                break
        snapshots = {}
        for bank in self.banks:
            try:
                records = await self.remote.snapshot(bank)
                self.apply_snapshot(bank, records)
                snapshots[bank] = {"status": "refreshed", "count": len(records)}
            except (RemoteError, ValueError) as exc:
                # No raw exception content from externally supplied data.
                snapshots[bank] = {
                    "status": "preserved",
                    "reason": str(exc) if isinstance(exc, RemoteError) else "invalid_timestamp",
                }
        return {
            "delivered": delivered,
            "delivery_error": error,
            "snapshots": snapshots,
            **self.status(),
        }

    def import_reviewed(self, records: list[dict]):
        """Accept reviewed records only; no automatic access to the real Engram database."""
        accepted = []
        for record in records:
            accepted.append(
                self.retain(
                    record["bank_id"],
                    record["content"],
                    record["created_at"],
                    "engram-" + str(record["source_id"]),
                    record.get("context", "Engram migration"),
                    {
                        "source": "engram",
                        "source_id": str(record["source_id"]),
                        "source_created_at": record["created_at"],
                        "source_updated_at": record.get("updated_at", ""),
                    },
                )
            )
        return accepted
