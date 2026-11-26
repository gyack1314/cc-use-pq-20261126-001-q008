"""记录目标端已证实的迁建进度和交接状态。"""

from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path
import sqlite3
import time

from strata.runtime.errors import missing, unavailable

JOURNAL = "relocation.sqlite3"

SCHEMA = (
    "CREATE TABLE IF NOT EXISTS meta(key TEXT PRIMARY KEY, value TEXT NOT NULL)",
    """
    CREATE TABLE IF NOT EXISTS objects(
        digest TEXT PRIMARY KEY,
        size INTEGER NOT NULL,
        state TEXT NOT NULL CHECK(state IN ('ready','suspect')),
        delivered_at INTEGER NOT NULL,
        checked_at INTEGER NOT NULL
    )
    """,
)


def journal_state(root: Path) -> str | None:
    """读取目标目录的交接状态；没有迁建日志时返回 None。"""
    path = root / JOURNAL
    if not path.exists():
        return None
    try:
        connection = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
        try:
            row = connection.execute("SELECT value FROM meta WHERE key='state'").fetchone()
        finally:
            connection.close()
    except sqlite3.Error as error:
        raise unavailable("Cannot read the relocation journal", detail=str(error)) from error
    return row[0] if row is not None else "copying"


class Journal:
    """目标目录内的迁建日志，登记已在目的端校验的字节。"""

    def __init__(self, root: Path, clock: Callable[[], int] | None = None, *, create: bool = False):
        self.path = root / JOURNAL
        self.clock = clock or (lambda: int(time.time()))
        if not self.path.exists():
            if not create:
                raise missing("relocation journal", str(root))
            root.mkdir(parents=True, exist_ok=True)
            with self.transaction() as connection:
                for statement in SCHEMA:
                    connection.execute(statement)

    @contextmanager
    def transaction(self) -> Iterator[sqlite3.Connection]:
        connection = sqlite3.connect(self.path, timeout=15, isolation_level=None)
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA busy_timeout=15000")
        connection.execute("PRAGMA synchronous=FULL")
        try:
            connection.execute("BEGIN IMMEDIATE")
            yield connection
            connection.commit()
        except BaseException:
            connection.rollback()
            raise
        finally:
            connection.close()

    def meta(self, key: str) -> str | None:
        with self.transaction() as connection:
            row = connection.execute("SELECT value FROM meta WHERE key=?", (key,)).fetchone()
            return row["value"] if row is not None else None

    def set_meta(self, key: str, value: object) -> None:
        with self.transaction() as connection:
            connection.execute(
                "INSERT INTO meta(key,value) VALUES(?,?) "
                "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                (key, str(value)),
            )

    def begin(self, migration: str, source: str, now: int) -> None:
        with self.transaction() as connection:
            for key, value in (("migration", migration), ("source", source), ("state", "copying"),
                               ("created_at", now), ("updated_at", now)):
                connection.execute("INSERT INTO meta(key,value) VALUES(?,?)", (key, str(value)))

    def state(self) -> str:
        return self.meta("state") or "copying"

    def set_state(self, state: str, now: int) -> None:
        with self.transaction() as connection:
            connection.execute(
                "INSERT INTO meta(key,value) VALUES('state',?) "
                "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                (state,),
            )
            connection.execute(
                "INSERT INTO meta(key,value) VALUES('updated_at',?) "
                "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                (str(now),),
            )
            if state == "committed":
                connection.execute(
                    "INSERT INTO meta(key,value) VALUES('committed_at',?) "
                    "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                    (str(now),),
                )

    def object(self, digest: str):
        with self.transaction() as connection:
            row = connection.execute("SELECT * FROM objects WHERE digest=?", (digest,)).fetchone()
            return dict(row) if row is not None else None

    def digests(self) -> set[str]:
        with self.transaction() as connection:
            return {row["digest"] for row in connection.execute("SELECT digest FROM objects")}

    def suspects(self) -> list[dict]:
        with self.transaction() as connection:
            return [dict(row) for row in connection.execute(
                "SELECT * FROM objects WHERE state='suspect' ORDER BY digest")]

    def mark(self, digest: str, size: int, state: str, now: int) -> None:
        with self.transaction() as connection:
            connection.execute(
                "INSERT INTO objects(digest,size,state,delivered_at,checked_at) VALUES(?,?,?,?,?) "
                "ON CONFLICT(digest) DO UPDATE SET size=excluded.size,state=excluded.state,"
                "checked_at=excluded.checked_at",
                (digest, size, state, now, now),
            )

    def drop(self, digest: str) -> None:
        with self.transaction() as connection:
            connection.execute("DELETE FROM objects WHERE digest=?", (digest,))

    def drop_except(self, keep: set[str]) -> int:
        with self.transaction() as connection:
            stale = [row["digest"] for row in connection.execute("SELECT digest FROM objects")
                     if row["digest"] not in keep]
            connection.executemany("DELETE FROM objects WHERE digest=?", ((d,) for d in stale))
            return len(stale)

    def page(self, after: str, limit: int) -> tuple[list[dict], str | None]:
        with self.transaction() as connection:
            rows = connection.execute(
                "SELECT * FROM objects WHERE digest>? ORDER BY digest LIMIT ?", (after, limit + 1),
            ).fetchall()
            items = [dict(row) for row in rows[:limit]]
            return items, items[-1]["digest"] if len(rows) > limit else None

    def stats(self) -> dict:
        with self.transaction() as connection:
            result = {"ready": {"count": 0, "bytes": 0}, "suspect": {"count": 0, "bytes": 0}}
            for row in connection.execute(
                    "SELECT state,COUNT(*) AS count,COALESCE(SUM(size),0) AS bytes "
                    "FROM objects GROUP BY state"):
                result[row["state"]] = {"count": row["count"], "bytes": row["bytes"]}
            return result
