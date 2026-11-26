"""可暂停续跑的档案库迁建：独立目标目录、逐对象校验、交接核对与切换。"""

from dataclasses import dataclass
from pathlib import Path
from sqlite3 import Connection
import time
from collections.abc import Callable
from uuid import uuid4

from strata.preservation.integrity import report
from strata.relocation.journal import JOURNAL, Journal, journal_state
from strata.runtime.database import Database
from strata.runtime.errors import VaultError, conflict, damaged, missing, unavailable
from strata.runtime.events import append
from strata.runtime.media import Media
from strata.transfer.manifest import integer, sha256

# 表 -> (主键, 不可变字段, 可变字段)。镜像时逐行核对，不可变字段不一致即目标目录被改动。
MIRROR_TABLES = {
    "collections": (("name",), ("retention_seconds", "created_at"), ("head",)),
    "deposits": (("id",), ("collection", "token", "parent", "manifest", "manifest_hash",
                          "created_at", "expires_at"), ("status", "revision")),
    "expected_parts": (("deposit", "digest"), ("size",), ()),
    "revisions": (("collection", "number"), ("deposit", "parent", "manifest_hash", "manifest",
                                             "published_at", "retain_until"), ("retired_at",)),
    "revision_parts": (("collection", "number", "digest"), (), ()),
    "holds": (("collection", "number", "reference"), ("reason", "placed_at"), ("released_at",)),
    "incidents": (("id",), ("digest", "opened_at"),
                  ("observed_at", "reason", "resolved_at", "resolution")),
    "received_parts": (("deposit", "digest"), ("received_at",), ()),
    "events": (("id",), ("collection", "kind", "entity", "at", "payload"), ()),
}
CORE_TABLES = ("collections", "deposits", "expected_parts", "revisions", "revision_parts",
               "holds", "incidents")

NEEDED = """
    SELECT p.digest FROM revision_parts p JOIN revisions r
    ON r.collection=p.collection AND r.number=p.number WHERE r.retired_at IS NULL
    UNION SELECT digest FROM received_parts
"""

# 未被引用但带有未结损坏记录的对象：只镜像为清扫计划，避免目的端目录出现悬空损坏记录。
CLEANUP_PLAN = """
    SELECT o.* FROM objects o
    WHERE o.sweep_state='live'
      AND EXISTS (SELECT 1 FROM incidents i WHERE i.digest=o.digest AND i.resolved_at IS NULL)
      AND NOT EXISTS (
          SELECT 1 FROM revision_parts p JOIN revisions r
          ON r.collection=p.collection AND r.number=p.number
          WHERE p.digest=o.digest AND r.retired_at IS NULL
      )
      AND NOT EXISTS (SELECT 1 FROM received_parts p WHERE p.digest=o.digest)
"""


@dataclass
class Snapshot:
    tables: dict[str, list[dict]]
    needed: set[str]
    objects: dict[str, dict]
    cleanup_plans: list[dict]


class Relocation:
    """把源库迁建到独立目标目录；进度记录在目标目录的迁建日志中。"""

    def __init__(self, source: Path, target: Path, clock: Callable[[], int] | None = None):
        self.source_root = Path(source)
        self.target_root = Path(target)
        self.clock = clock or (lambda: int(time.time()))
        self._media: dict[str, Media] = {}

    # --- 目录与日志句柄 -------------------------------------------------

    def _source_db(self) -> Database:
        if not (self.source_root / "catalog.sqlite3").is_file():
            raise missing("source vault catalog", str(self.source_root))
        return Database(self.source_root / "catalog.sqlite3", self.clock)

    def _target_db(self) -> Database:
        return Database(self.target_root / "catalog.sqlite3", self.clock)

    def _journal(self, *, create: bool = False) -> Journal:
        return Journal(self.target_root, self.clock, create=create)

    def _media_for(self, root: Path) -> Media:
        key = str(root)
        if key not in self._media:
            self._media[key] = Media(root)
        return self._media[key]

    def _source_media(self) -> Media:
        return self._media_for(self.source_root / "objects")

    def _target_media(self) -> Media:
        return self._media_for(self.target_root / "objects")

    @staticmethod
    def _mid(journal: Journal) -> str:
        migration = journal.meta("migration")
        if migration is None:
            raise unavailable("Relocation journal is missing its identity")
        return migration

    def _require_copying(self) -> Journal:
        journal = self._journal()
        state = journal.state()
        if state != "copying":
            raise conflict("Relocation no longer accepts changes", state=state)
        if journal.meta("source") != str(self.source_root.resolve()):
            raise conflict("Relocation journal names a different source",
                           recorded=journal.meta("source"))
        return journal

    # --- 迁建生命期 -----------------------------------------------------

    def start(self) -> dict:
        """建立目标目录和迁建日志；同一对目录重复调用返回同一次迁建。"""
        source_db = self._source_db()
        if journal_state(self.target_root) is not None:
            journal = self._journal()
            if journal.meta("migration") is None:
                # 上次 start 在日志身份落盘前中断；目录里只应有空日志，重新初始化。
                others = [entry.name for entry in self.target_root.iterdir()
                          if entry.name != JOURNAL]
                if others:
                    raise conflict("Relocation target directory must be empty",
                                   target=str(self.target_root), leftovers=others)
                journal.path.unlink()
            else:
                if journal.state() == "copying":
                    journal = self._require_copying()
                return {"migration": self._mid(journal), "state": journal.state(),
                        "resumed": True, "source": journal.meta("source"),
                        "target": str(self.target_root.resolve())}
        if self.target_root.exists():
            if not self.target_root.is_dir() or any(self.target_root.iterdir()):
                raise conflict("Relocation target directory must be empty",
                               target=str(self.target_root))
        else:
            self.target_root.mkdir(parents=True)
        # 先写日志身份再建目录内容：中断后重跑 start 仍能继续同一次迁建。
        journal = self._journal(create=True)
        migration = uuid4().hex
        now = self.clock()
        journal.begin(migration, str(self.source_root.resolve()), now)
        self._target_db()
        self._media_for(self.target_root / "objects")
        with source_db.transaction() as connection:
            append(connection, None, "relocation_started", migration, now,
                   target=str(self.target_root.resolve()))
        return {"migration": migration, "state": "copying", "resumed": False,
                "source": str(self.source_root.resolve()),
                "target": str(self.target_root.resolve())}

    def sync(self, *, max_objects: int | None = None, max_bytes: int | None = None) -> dict:
        """执行一轮可中断的镜像与交付；已证实的进度在重跑时继续有效。"""
        journal = self._require_copying()
        if max_objects is not None:
            integer(max_objects, 0, 2**63 - 1, "object limit")
        if max_bytes is not None:
            integer(max_bytes, 0, 2**63 - 1, "byte limit")
        source_db = self._source_db()
        with source_db.transaction() as source:
            self._refresh_obligations(source, journal)
            snapshot = self._snapshot(source)
        result = self._apply(snapshot, journal, max_objects=max_objects,
                             max_bytes=max_bytes, source=source_db)
        return {"migration": self._mid(journal), "state": "copying", **result}

    def status(self) -> dict:
        """分辨目的端已校验字节、尚未交付的变更，以及是否可以停写切换。"""
        journal = self._journal()
        if journal.meta("source") != str(self.source_root.resolve()):
            raise conflict("Relocation journal names a different source",
                           recorded=journal.meta("source"))
        state = journal.state()
        result = {"migration": self._mid(journal), "state": state,
                  "source": journal.meta("source"),
                  "target": str(self.target_root.resolve()),
                  "verified_at_target": journal.stats()}
        if state != "copying":
            return result
        source_db = self._source_db()
        with source_db.transaction(write=False) as source:
            reserved = source.execute(
                "SELECT COUNT(*) AS count,COALESCE(SUM(o.size),0) AS bytes "
                "FROM relocation_deliveries d LEFT JOIN objects o ON o.digest=d.digest "
                "WHERE d.migration=?", (self._mid(journal),),
            ).fetchone()
            result["source_obligations"] = dict(reserved)
            result["handover"] = self._validate(source, journal)
        return result

    def verify(self, *, after: str = "", limit: int = 50) -> dict:
        """复核目的端已登记的对象；损坏者改记为待重新交付。"""
        journal = self._require_copying()
        if after:
            sha256(after)
        integer(limit, 1, 200, "verification limit")
        rows, next_after = journal.page(after, limit)
        media = self._target_media()
        suspects = []
        for row in rows:
            digest, size = row["digest"], row["size"]
            try:
                media.verify(digest, size)
            except VaultError:
                journal.mark(digest, size, "suspect", self.clock())
                suspects.append(digest)
            else:
                journal.mark(digest, size, "ready", self.clock())
        return {"checked": len(rows), "suspects": suspects, "next_after": next_after}

    def check(self) -> dict:
        """只读地核对交接条件；ready 为真时才可以停止源库写入并切换。"""
        journal = self._require_copying()
        source_db = self._source_db()
        with source_db.transaction(write=False) as source:
            result = self._validate(source, journal)
        return {"migration": self._mid(journal), "state": "copying", **result}

    def cutover(self) -> dict:
        """在停止源库写入的窗口内补齐变化、核对交接并放开目标目录。"""
        journal = self._journal()
        if journal.meta("source") != str(self.source_root.resolve()):
            raise conflict("Relocation journal names a different source",
                           recorded=journal.meta("source"))
        state = journal.state()
        if state == "committed":
            return {"migration": self._mid(journal), "state": "committed",
                    "committed_at": journal.meta("committed_at"), "idempotent": True}
        if state != "copying":
            raise conflict("Relocation no longer accepts changes", state=state)
        suspects = journal.suspects()
        if suspects:
            raise conflict("Target objects recorded ready failed a later check; "
                           "deliver or verify them again before cutting over",
                           suspects=[row["digest"] for row in suspects[:5]])
        migration = self._mid(journal)
        source_db = self._source_db()
        with source_db.transaction() as source:
            # 写锁覆盖整个窗口：源库无法在此期间改变，无需重读全部字节。
            self._refresh_obligations(source, journal)
            snapshot = self._snapshot(source)
            applied = self._apply(snapshot, journal, max_objects=None,
                                  max_bytes=None, source=source)
            handover = self._validate(source, journal)
            if not handover["ready"]:
                raise conflict("Handover validation failed; source writes may resume",
                               blockers=handover["blockers"])
            now = self.clock()
            row = source.execute(
                "SELECT * FROM events WHERE kind='relocation_committed' AND entity=?",
                (migration,),
            ).fetchone()
            if row is None:
                append(source, None, "relocation_committed", migration, now,
                       target=str(self.target_root.resolve()))
                row = source.execute(
                    "SELECT * FROM events WHERE kind='relocation_committed' AND entity=?",
                    (migration,),
                ).fetchone()
            source.execute("DELETE FROM relocation_deliveries WHERE migration=?", (migration,))
            with self._target_db().transaction() as target:
                self._ensure_event(target, dict(row))
        journal.set_state("committed", self.clock())
        return {"migration": migration, "state": "committed",
                "delivery": applied["delivery"], "handover": handover}

    def abort(self) -> dict:
        """放弃迁建：解除源库交付责任，目标目录不得作为档案库使用。"""
        journal = self._require_copying()
        migration = self._mid(journal)
        source_db = self._source_db()
        with source_db.transaction() as source:
            source.execute("DELETE FROM relocation_deliveries WHERE migration=?", (migration,))
            append(source, None, "relocation_aborted", migration, self.clock())
        journal.set_state("aborted", self.clock())
        return {"migration": migration, "state": "aborted"}

    # --- 源库交付责任 -----------------------------------------------------

    def _needed(self, source: Connection) -> set[str]:
        return {row["digest"] for row in source.execute(NEEDED)}

    def _refresh_obligations(self, source: Connection, journal: Journal) -> None:
        """登记仍需补交的对象；已交付者的责任保留到迁建确认。"""
        migration = self._mid(journal)
        needed = self._needed(source)
        delivered = journal.digests()
        current = {row["digest"] for row in source.execute(
            "SELECT digest FROM relocation_deliveries WHERE migration=?", (migration,))}
        now = self.clock()
        source.executemany(
            "INSERT OR IGNORE INTO relocation_deliveries(migration,digest,needed_at) "
            "VALUES(?,?,?)",
            ((migration, digest, now) for digest in sorted(needed - current)),
        )
        source.executemany(
            "DELETE FROM relocation_deliveries WHERE migration=? AND digest=?",
            ((migration, digest) for digest in sorted(current - needed - delivered)),
        )

    # --- 快照与镜像 -------------------------------------------------------

    def _snapshot(self, source: Connection) -> Snapshot:
        tables = {}
        for table in (*CORE_TABLES, "received_parts"):
            tables[table] = [dict(row) for row in source.execute(f"SELECT * FROM {table}")]
        with self._target_db().transaction(write=False) as target:
            floor = target.execute("SELECT COALESCE(MAX(id),0) AS floor FROM events").fetchone()
        tables["events"] = [dict(row) for row in source.execute(
            "SELECT * FROM events WHERE id>? ORDER BY id", (floor["floor"],))]
        return Snapshot(
            tables=tables,
            needed=self._needed(source),
            objects={row["digest"]: dict(row)
                     for row in source.execute("SELECT * FROM objects")},
            cleanup_plans=[dict(row) for row in source.execute(CLEANUP_PLAN)],
        )

    def _apply(self, snapshot: Snapshot, journal: Journal, *, max_objects: int | None,
               max_bytes: int | None, source) -> dict:
        self._clean_target_staging()
        target_db = self._target_db()
        mirrored = {}
        journal_drops = []
        with target_db.transaction() as target:
            for table in CORE_TABLES:
                mirrored[table] = self._mirror_table(target, table, snapshot.tables[table])
            mirrored["objects"] = self._mirror_objects(target, snapshot, journal_drops)
        for digest in journal_drops:
            journal.drop(digest)
        with target_db.transaction(write=False) as target:
            keep = {row["digest"] for row in target.execute("SELECT digest FROM objects")}
        journal.drop_except(keep)
        delivery = self._deliver(snapshot, journal, max_objects, max_bytes, source)
        with target_db.transaction() as target:
            mirrored["received_parts"] = self._mirror_received_parts(
                target, snapshot.tables["received_parts"])
            mirrored["events"] = self._mirror_events(target, snapshot.tables["events"])
        return {"mirrored": mirrored, "delivery": delivery}

    def _mirror_table(self, target: Connection, table: str, rows: list[dict]) -> dict:
        key, immutable, mutable = MIRROR_TABLES[table]
        existing = {}
        for row in target.execute(f"SELECT * FROM {table}"):
            record = dict(row)
            existing[tuple(record[field] for field in key)] = record
        wanted = {tuple(row[field] for field in key): row for row in rows}
        extra = sorted(set(existing) - set(wanted))
        if extra:
            raise conflict("Target catalog holds rows the source never wrote",
                           table=table, samples=[str(item) for item in extra[:5]])
        added = updated = 0
        for identity, row in wanted.items():
            current = existing.get(identity)
            if current is None:
                fields = (*key, *immutable, *mutable)
                target.execute(
                    f"INSERT INTO {table}({','.join(fields)}) "
                    f"VALUES({','.join('?' for _ in fields)})",
                    tuple(row[field] for field in fields),
                )
                added += 1
                continue
            for field in immutable:
                if current[field] != row[field]:
                    raise conflict("Target catalog diverges from the source",
                                   table=table, field=field, identity=str(identity))
            changes = {field: row[field] for field in mutable if current[field] != row[field]}
            if changes:
                assignments = ",".join(f"{field}=?" for field in changes)
                target.execute(
                    f"UPDATE {table} SET {assignments} "
                    f"WHERE {' AND '.join(f'{field}=?' for field in key)}",
                    (*changes.values(), *identity),
                )
                updated += 1
        return {"added": added, "updated": updated}

    def _mirror_objects(self, target: Connection, snapshot: Snapshot,
                        journal_drops: list[str]) -> dict:
        rows = {row["digest"]: dict(row) for row in target.execute("SELECT * FROM objects")}
        marked = plans = removed = 0
        for digest, row in sorted(snapshot.objects.items()):
            if row["sweep_state"] != "marked":
                continue
            current = rows.get(digest)
            if current is None:
                target.execute(
                    "INSERT INTO objects(digest,size,added_at,verified_at,sweep_state,marked_at)"
                    " VALUES(?,?,?,?,'marked',?)",
                    (digest, row["size"], row["added_at"], row["verified_at"], row["marked_at"]),
                )
                marked += 1
            else:
                if current["size"] != row["size"]:
                    raise conflict("Target catalog diverges from the source",
                                   table="objects", field="size", identity=digest)
                if current["sweep_state"] != "marked" or current["marked_at"] != row["marked_at"]:
                    target.execute(
                        "UPDATE objects SET sweep_state='marked',marked_at=? WHERE digest=?",
                        (row["marked_at"], digest),
                    )
                    journal_drops.append(digest)
                    marked += 1
        for row in snapshot.cleanup_plans:
            if row["digest"] not in rows:
                target.execute(
                    "INSERT INTO objects(digest,size,added_at,verified_at,sweep_state,marked_at)"
                    " VALUES(?,?,?,?,'marked',?)",
                    (row["digest"], row["size"], row["added_at"], row["verified_at"],
                     self.clock()),
                )
                plans += 1
        for digest, current in sorted(rows.items()):
            if digest in snapshot.objects or digest in snapshot.needed:
                continue
            self._target_media().remove(digest)
            target.execute("DELETE FROM objects WHERE digest=?", (digest,))
            journal_drops.append(digest)
            removed += 1
        return {"marked": marked, "cleanup_plans": plans, "removed": removed}

    def _mirror_received_parts(self, target: Connection, rows: list[dict]) -> dict:
        wanted = {(row["deposit"], row["digest"]): row for row in rows}
        existing = {}
        for row in target.execute("SELECT * FROM received_parts"):
            record = dict(row)
            existing[(record["deposit"], record["digest"])] = record
        removed = 0
        for identity in sorted(set(existing) - set(wanted)):
            target.execute("DELETE FROM received_parts WHERE deposit=? AND digest=?", identity)
            removed += 1
        stored = {row["digest"] for row in target.execute("SELECT digest FROM objects")}
        added = deferred = 0
        for identity, row in sorted(wanted.items()):
            current = existing.get(identity)
            if current is not None:
                if current["received_at"] != row["received_at"]:
                    raise conflict("Target catalog diverges from the source",
                                   table="received_parts", field="received_at",
                                   identity=str(identity))
                continue
            if row["digest"] not in stored:
                deferred += 1
                continue
            target.execute(
                "INSERT INTO received_parts(deposit,digest,received_at) VALUES(?,?,?)",
                (row["deposit"], row["digest"], row["received_at"]),
            )
            added += 1
        return {"added": added, "removed": removed, "deferred": deferred}

    def _mirror_events(self, target: Connection, rows: list[dict]) -> dict:
        added = 0
        for row in rows:
            self._ensure_event(target, row)
            added += 1
        return {"added": added}

    def _ensure_event(self, target: Connection, row: dict) -> None:
        current = target.execute("SELECT * FROM events WHERE id=?", (row["id"],)).fetchone()
        if current is not None:
            record = dict(current)
            if any(record[field] != row[field] for field in MIRROR_TABLES["events"][1]):
                raise conflict("Target catalog diverges from the source",
                               table="events", identity=str(row["id"]))
            return
        target.execute(
            "INSERT INTO events(id,collection,kind,entity,at,payload) VALUES(?,?,?,?,?,?)",
            (row["id"], row["collection"], row["kind"], row["entity"], row["at"], row["payload"]),
        )

    # --- 字节交付 ---------------------------------------------------------

    def _deliver(self, snapshot: Snapshot, journal: Journal, max_objects: int | None,
                 max_bytes: int | None, source) -> dict:
        candidates: dict[str, dict | None] = {}
        for digest in sorted(snapshot.needed):
            entry = journal.object(digest)
            if entry is not None and entry["state"] == "ready":
                continue
            candidates[digest] = snapshot.objects.get(digest)
        for entry in journal.suspects():
            digest = entry["digest"]
            if digest not in candidates:
                row = snapshot.objects.get(digest)
                if row is not None and row["sweep_state"] == "live":
                    candidates[digest] = row
        delivered = verified = 0
        done_bytes = 0
        failed = []
        remaining = 0
        with self._target_db().transaction(write=False) as target:
            live = {row["digest"] for row in target.execute(
                "SELECT digest FROM objects WHERE sweep_state='live'")}
        for digest, row in sorted(candidates.items()):
            if row is None:
                failed.append({"digest": digest, "reason": "absent_from_source_catalog"})
                continue
            limited = (max_objects is not None and delivered + verified >= max_objects) or \
                      (max_bytes is not None and done_bytes >= max_bytes)
            if limited:
                remaining += 1
                continue
            outcome, reason = self._deliver_one(digest, row, journal, live, source)
            if outcome == "failed":
                failed.append({"digest": digest, "reason": reason})
            else:
                if outcome == "delivered":
                    delivered += 1
                else:
                    verified += 1
                done_bytes += row["size"]
        return {"delivered": delivered, "verified": verified, "bytes": done_bytes,
                "failed": failed, "remaining": remaining + len(failed)}

    def _deliver_one(self, digest: str, row: dict, journal: Journal, live: set[str],
                     source) -> tuple[str, str | None]:
        size = row["size"]
        now = self.clock()
        if journal.object(digest) is None and digest in live:
            try:
                self._target_media().verify(digest, size)
            except VaultError:
                pass
            else:
                journal.mark(digest, size, "ready", now)
                return "verified", None
        try:
            with self._source_media().path(digest).open("rb") as stream:
                self._target_media().install(digest, size, stream)
        except FileNotFoundError:
            self._report_damage(source, damaged(digest, "missing"))
            return "failed", "missing"
        except VaultError as error:
            if error.code != "invalid_request":
                raise
            try:
                self._source_media().verify(digest, size)
            except VaultError as source_error:
                self._report_damage(source, source_error)
                return "failed", source_error.details["reason"]
            raise unavailable("Target media rejected bytes that verify at the source",
                              digest=digest) from None
        except OSError as error:
            raise unavailable("Could not read source archive media",
                              digest=digest, detail=str(error)) from error
        with self._target_db().transaction() as target:
            current = target.execute("SELECT * FROM objects WHERE digest=?", (digest,)).fetchone()
            if current is None:
                target.execute(
                    "INSERT INTO objects(digest,size,added_at,verified_at,sweep_state,marked_at)"
                    " VALUES(?,?,?,?,'live',NULL)",
                    (digest, size, row["added_at"], now),
                )
            else:
                if current["size"] != size:
                    raise conflict("Target catalog diverges from the source",
                                   table="objects", field="size", identity=digest)
                target.execute(
                    "UPDATE objects SET sweep_state='live',marked_at=NULL,verified_at=? "
                    "WHERE digest=?",
                    (now, digest),
                )
        journal.mark(digest, size, "ready", now)
        live.add(digest)
        return "delivered", None

    def _report_damage(self, source, error: VaultError) -> None:
        now = self.clock()
        if isinstance(source, Database):
            with source.transaction() as connection:
                report(connection, error, now)
        else:
            report(source, error, now)

    def _clean_target_staging(self) -> None:
        root = self._target_media().root
        for path in root.glob("[a-f0-9][a-f0-9]/.pending-*"):
            suffix = path.name.removeprefix(".pending-")
            if (path.is_file() and len(suffix) == 32
                    and all(character in "0123456789abcdef" for character in suffix)):
                path.unlink(missing_ok=True)

    # --- 交接校验 ---------------------------------------------------------

    def _validate(self, source: Connection, journal: Journal) -> dict:
        blockers = []
        target_db = self._target_db()
        with target_db.transaction(write=False) as target:
            for table in MIRROR_TABLES:
                finding = self._compare_table(source, target, table)
                if finding is not None:
                    blockers.append(finding)
            target_objects = {row["digest"]: dict(row)
                              for row in target.execute("SELECT * FROM objects")}
        source_objects = {row["digest"]: dict(row)
                          for row in source.execute("SELECT * FROM objects")}
        extra = sorted(set(target_objects) - set(source_objects))
        if extra:
            blockers.append({"table": "objects", "pending_removal": len(extra),
                             "samples": extra[:5]})
        needed = self._needed(source)
        pending = []
        ready_bytes = pending_bytes = 0
        for digest in sorted(needed):
            row = source_objects.get(digest)
            if row is None:
                pending.append({"digest": digest, "reason": "absent_from_source_catalog"})
                continue
            current = target_objects.get(digest)
            entry = journal.object(digest)
            if current is None or current["sweep_state"] != "live":
                pending.append({"digest": digest, "reason": "not_delivered"})
                pending_bytes += row["size"]
            elif current["size"] != row["size"]:
                raise conflict("Target catalog diverges from the source",
                               table="objects", field="size", identity=digest)
            elif entry is None:
                pending.append({"digest": digest, "reason": "unconfirmed"})
                pending_bytes += row["size"]
            elif entry["state"] != "ready":
                pending.append({"digest": digest, "reason": "suspect"})
                pending_bytes += row["size"]
            else:
                ready_bytes += row["size"]
        if pending:
            blockers.append({"table": "objects", "pending": len(pending),
                             "samples": pending[:5]})
        suspects = journal.suspects()
        if suspects:
            blockers.append({"table": "journal", "suspect": len(suspects),
                             "samples": [row["digest"] for row in suspects[:5]]})
        missing_marked = sorted(
            digest for digest, row in source_objects.items()
            if row["sweep_state"] == "marked"
            and target_objects.get(digest, {}).get("sweep_state") != "marked"
        )
        if missing_marked:
            blockers.append({"table": "objects", "marked_pending": len(missing_marked),
                             "samples": missing_marked[:5]})
        needed_bytes = sum(source_objects[digest]["size"] for digest in needed
                       if digest in source_objects)
        return {
            "ready": not blockers,
            "blockers": blockers,
            "objects": {
                "needed": len(needed), "needed_bytes": needed_bytes,
                "ready": len(needed) - len(pending), "ready_bytes": ready_bytes,
                "pending": len(pending), "pending_bytes": pending_bytes,
            },
        }

    def _compare_table(self, source: Connection, target: Connection, table: str) -> dict | None:
        key, immutable, mutable = MIRROR_TABLES[table]
        source_rows = {}
        for row in source.execute(f"SELECT * FROM {table}"):
            record = dict(row)
            source_rows[tuple(record[field] for field in key)] = record
        target_rows = {}
        for row in target.execute(f"SELECT * FROM {table}"):
            record = dict(row)
            target_rows[tuple(record[field] for field in key)] = record
        extra = sorted(set(target_rows) - set(source_rows))
        if extra and table != "received_parts":
            raise conflict("Target catalog holds rows the source never wrote",
                           table=table, samples=[str(item) for item in extra[:5]])
        missing = changed = 0
        samples = []
        for identity, row in sorted(source_rows.items()):
            current = target_rows.get(identity)
            if current is None:
                missing += 1
                samples.append(str(identity))
                continue
            for field in immutable:
                if current[field] != row[field]:
                    raise conflict("Target catalog diverges from the source",
                                   table=table, field=field, identity=str(identity))
            if any(current[field] != row[field] for field in mutable):
                changed += 1
                samples.append(str(identity))
        if not missing and not changed and not extra:
            return None
        finding = {"table": table, "missing": missing, "changed": changed,
                   "samples": samples[:5]}
        if extra:
            finding["extra"] = len(extra)
        return finding
