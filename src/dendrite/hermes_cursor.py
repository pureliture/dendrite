"""Hermes 증분 capture의 spool-private cursor state와 logical message key.

cursor state는 **durable delivery ledger**다. shipped key는 reconcile이 enqueue할 때가
아니라 drain이 마지막 chunk의 ingress ack를 받은 시점에만 기록된다(또는 reconcile이
이미 acked인 동일 window를 만났을 때 selection_digest 동치로 입양). 따라서 cursor가
지나간 row는 항상 server에 durable하게 확인된 row다. terminal delivery failure는
cursor가 앞으로 가지 않으므로 다음 scan이 자연스럽게 같은 row를 다시 본다.

raw session id, raw store path, 본문은 저장하지 않는다. hash된 key와 rowid뿐이다.
"""
from __future__ import annotations

import hashlib
import os
import sqlite3
from pathlib import Path

CURSOR_DB_FILENAME = "hermes-incremental-cursor.sqlite3"
CURSOR_LOCK_FILENAME = "hermes-incremental-cursor.lock"
CURSOR_USER_VERSION = 3


def default_cursor_db_path(spool_root: Path | str) -> Path:
    return Path(spool_root) / "state" / CURSOR_DB_FILENAME


def logical_message_key(row) -> str:
    """row의 stable identity를 결정한다. 우선순위는 display_identity → message_uid → rowid.

    display_identity는 upstream이 content에서 유도하는 digest다. compression clone은
    이 값을 byte-exact하게 복사하므로 clone dedupe의 primary key다. 같은 rowid의
    in-place rewrite는 identity를 바꾸므로 rewritten 본문과 pre-rewrite twin이 서로
    다른 key를 갖고 둘 다 append-only history에 남는다. message_uid는 rewrite에도
    유지되는 호환/미래 schema 필드라 twin의 original 본문을 가릴 수 있어 둘째로 둔다.
    """
    display_identity = row["display_identity"] if _has_key(row, "display_identity") else None
    if isinstance(display_identity, memoryview):
        display_identity = display_identity.tobytes()
    if isinstance(display_identity, (bytes, bytearray)) and len(display_identity) > 0:
        # upstream은 sha256 digest를 BLOB로 저장하지만, 비정상/미래 schema가 의미 있는
        # bytes를 넣더라도 cursor state에 원형을 복사하지 않도록 한 번 더 해시한다.
        digest = hashlib.sha256(bytes(display_identity)).hexdigest()
        return f"display:{digest}"
    if isinstance(display_identity, str) and display_identity.strip():
        digest = hashlib.sha256(display_identity.encode("utf-8", "surrogatepass")).hexdigest()
        return f"display:{digest}"
    uid = row["message_uid"] if _has_key(row, "message_uid") else None
    if isinstance(uid, str) and uid.strip():
        digest = hashlib.sha256(uid.encode("utf-8", "surrogatepass")).hexdigest()
        return f"uid:{digest}"
    return f"rowid:{int(row['rowid'])}"


def _has_key(row, name: str) -> bool:
    try:
        row[name]
        return True
    except (KeyError, IndexError):
        return False


def stable_key_prefixes() -> tuple[str, ...]:
    """storage generation을 넘어 유효한 content-derived key prefix."""
    return ("display:", "uid:")


class HermesIncrementalCursorStore:
    """spool-private SQLite cursor state. drain과 reconcile이 함께 쓰므로 busy timeout을 둔다."""

    def __init__(self, path: Path | str, *, create: bool = True):
        self.path = Path(path)
        self._memory = not create and not self.path.exists()
        if self._memory:
            self.conn = sqlite3.connect(":memory:")
        else:
            self._validate_paths()
            if create:
                self.path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
                os.chmod(self.path.parent, 0o700)
                self.conn = sqlite3.connect(self.path, timeout=10.0)
            else:
                uri = self.path.resolve().as_uri() + "?mode=ro"
                self.conn = sqlite3.connect(uri, uri=True, timeout=10.0)
        self.conn.row_factory = sqlite3.Row
        if self._memory or create:
            self._initialize()
        else:
            self._validate_existing_schema()
        if not self._memory and create:
            os.chmod(self.path, 0o600)

    def close(self) -> None:
        self.conn.close()

    def _validate_paths(self) -> None:
        if self.path.is_symlink():
            raise ValueError("cursor state path must not be a symlink")
        if self.path.parent.exists() and self.path.parent.is_symlink():
            raise ValueError("cursor state directory must not be a symlink")

    def _initialize(self) -> None:
        with self.conn:
            self.conn.execute(
                "CREATE TABLE IF NOT EXISTS sessions ("
                "profile TEXT NOT NULL, "
                "session_id_hash TEXT NOT NULL, "
                "cursor_rowid INTEGER NOT NULL, "
                "storage_generation INTEGER NOT NULL, "
                "migration_action TEXT NOT NULL DEFAULT '', "
                "store_inode INTEGER NOT NULL DEFAULT 0, "
                "store_birthtime REAL NOT NULL DEFAULT 0, "
                "updated_at TEXT NOT NULL, "
                "PRIMARY KEY (profile, session_id_hash))"
            )
            self.conn.execute(
                "CREATE TABLE IF NOT EXISTS shipped_messages ("
                "profile TEXT NOT NULL, "
                "session_id_hash TEXT NOT NULL, "
                "message_key TEXT NOT NULL, "
                "first_rowid INTEGER NOT NULL, "
                "first_seen_at TEXT NOT NULL, "
                "generation INTEGER NOT NULL DEFAULT 0, "
                "PRIMARY KEY (profile, session_id_hash, message_key))"
            )
            self._migrate_sessions_columns()
            self._migrate_shipped_columns()
            self.conn.execute(f"PRAGMA user_version = {CURSOR_USER_VERSION}")

    def _migrate_sessions_columns(self) -> None:
        # 이 command는 아직 release되지 않았지만 dev cursor DB가 남아 있을 수 있으므로
        # additive하게만 옮긴다.
        columns = {
            str(row["name"])
            for row in self.conn.execute("PRAGMA table_info(sessions)")
        }
        for name, ddl in (
            ("store_inode", "ALTER TABLE sessions ADD COLUMN store_inode INTEGER NOT NULL DEFAULT 0"),
            ("store_birthtime", "ALTER TABLE sessions ADD COLUMN store_birthtime REAL NOT NULL DEFAULT 0"),
        ):
            if name not in columns:
                self.conn.execute(ddl)

    def _migrate_shipped_columns(self) -> None:
        # generation은 key가 기록된 store generation이다. dedupe visibility는
        # generation을 넘어 유지하되, spot-check의 rowid 위치 기대는 현재 generation의
        # key에만 적용해야 반복 false reset이 생기지 않는다.
        columns = {
            str(row["name"])
            for row in self.conn.execute("PRAGMA table_info(shipped_messages)")
        }
        if "generation" not in columns:
            self.conn.execute(
                "ALTER TABLE shipped_messages ADD COLUMN generation INTEGER NOT NULL DEFAULT 0"
            )

    def _validate_existing_schema(self) -> None:
        tables = {
            str(row["name"])
            for row in self.conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'")
        }
        if not {"sessions", "shipped_messages"}.issubset(tables):
            raise ValueError("cursor_state_unreadable")
        version = self.conn.execute("PRAGMA user_version").fetchone()[0]
        if int(version or 0) > CURSOR_USER_VERSION:
            raise ValueError("cursor_state_unsupported")

    def session_state(self, profile: str, session_id_hash: str) -> dict | None:
        row = self.conn.execute(
            "SELECT * FROM sessions WHERE profile = ? AND session_id_hash = ?",
            (profile, session_id_hash),
        ).fetchone()
        if row is None:
            return None
        return {key: row[key] for key in row.keys()}

    def shipped_keys(self, profile: str, session_id_hash: str) -> set[str]:
        rows = self.conn.execute(
            "SELECT message_key FROM shipped_messages WHERE profile = ? AND session_id_hash = ?",
            (profile, session_id_hash),
        ).fetchall()
        return {str(row["message_key"]) for row in rows}

    def shipped_key_samples(
        self,
        profile: str,
        session_id_hash: str,
        *,
        generation: int,
        limit: int = 8,
    ) -> list[tuple[int, str]]:
        """spot-check용으로 rowid 범위에 고르게 퍼진 (first_rowid, key) sample을 고른다.

        현재 generation의 key만 본다. 이전 generation key는 content dedupe memory로는
        유효하지만, 그 rowid 위치 기대는 이미 교체된 store에 대한 것이라 mismatch가
        나는 것이 정상이다. 그것까지 sample에 섞으면 reset이 매 run 반복된다.
        """
        rows = self.conn.execute(
            "SELECT first_rowid, message_key FROM shipped_messages "
            "WHERE profile = ? AND session_id_hash = ? AND generation = ? ORDER BY first_rowid",
            (profile, session_id_hash, int(generation)),
        ).fetchall()
        pairs = [(int(row["first_rowid"]), str(row["message_key"])) for row in rows]
        if len(pairs) <= limit:
            return pairs
        step = len(pairs) / limit
        return [pairs[int(index * step)] for index in range(limit)]

    def record_window_delivery(
        self,
        profile: str,
        session_id_hash: str,
        key_rowids: list[tuple[str, int]],
        *,
        generation: int,
        now: str,
    ) -> None:
        """drain이 durable delivery를 확인한 row의 key만 기록한다. enqueue 시점에는 절대 호출하지 않는다."""
        if not key_rowids:
            return
        with self.conn:
            self.conn.executemany(
                "INSERT INTO shipped_messages "
                "(profile, session_id_hash, message_key, first_rowid, first_seen_at, generation) "
                "VALUES (?, ?, ?, ?, ?, ?) "
                "ON CONFLICT(profile, session_id_hash, message_key) DO UPDATE SET "
                # 같은 content가 새 generation에서 실제로 다시 배송되면 위치 기대는
                # 최신 delivery 증거를 따른다. first_seen_at은 최초 관측을 유지한다.
                "first_rowid = excluded.first_rowid, generation = excluded.generation",
                [
                    (profile, session_id_hash, key, int(rowid), now, int(generation))
                    for key, rowid in key_rowids
                ],
            )

    def adopt_rows(
        self,
        profile: str,
        session_id_hash: str,
        rows: list,
        *,
        generation: int,
        migration_action: str,
        now: str,
    ) -> None:
        """operator가 명시한 adopt-current migration 전용. delivery 증명 없이 baseline을 채택한다."""
        with self.conn:
            self.conn.executemany(
                "INSERT OR IGNORE INTO shipped_messages "
                "(profile, session_id_hash, message_key, first_rowid, first_seen_at, generation) "
                "VALUES (?, ?, ?, ?, ?, ?)",
                [
                    (profile, session_id_hash, logical_message_key(row), int(row["rowid"]), now, int(generation))
                    for row in rows
                ],
            )
            highest = max((int(row["rowid"]) for row in rows), default=0)
            if highest:
                self._upsert_cursor(
                    profile,
                    session_id_hash,
                    cursor_rowid=highest,
                    generation=generation,
                    migration_action=migration_action,
                    now=now,
                    store_inode=0,
                    store_birthtime=0.0,
                )

    def mark_cursor(
        self,
        profile: str,
        session_id_hash: str,
        *,
        cursor_rowid: int,
        generation: int,
        migration_action: str,
        now: str,
        store_inode: int = 0,
        store_birthtime: float = 0.0,
    ) -> None:
        with self.conn:
            self._upsert_cursor(
                profile,
                session_id_hash,
                cursor_rowid=cursor_rowid,
                generation=generation,
                migration_action=migration_action,
                now=now,
                store_inode=store_inode,
                store_birthtime=store_birthtime,
            )

    def _upsert_cursor(
        self,
        profile: str,
        session_id_hash: str,
        *,
        cursor_rowid: int,
        generation: int,
        migration_action: str,
        now: str,
        store_inode: int,
        store_birthtime: float,
    ) -> None:
        self.conn.execute(
            "INSERT INTO sessions "
            "(profile, session_id_hash, cursor_rowid, storage_generation, migration_action, "
            "store_inode, store_birthtime, updated_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?) "
            "ON CONFLICT(profile, session_id_hash) DO UPDATE SET "
            "cursor_rowid = CASE "
            "WHEN sessions.storage_generation = excluded.storage_generation "
            "THEN MAX(sessions.cursor_rowid, excluded.cursor_rowid) "
            "ELSE excluded.cursor_rowid END, "
            "storage_generation = excluded.storage_generation, "
            "migration_action = CASE "
            "WHEN sessions.migration_action = '' THEN excluded.migration_action "
            "ELSE sessions.migration_action END, "
            "store_inode = CASE WHEN excluded.store_inode != 0 THEN excluded.store_inode "
            "ELSE sessions.store_inode END, "
            "store_birthtime = CASE WHEN excluded.store_birthtime != 0 THEN excluded.store_birthtime "
            "ELSE sessions.store_birthtime END, "
            "updated_at = excluded.updated_at",
            (
                profile,
                session_id_hash,
                int(cursor_rowid),
                int(generation),
                migration_action,
                int(store_inode),
                float(store_birthtime),
                now,
            ),
        )
