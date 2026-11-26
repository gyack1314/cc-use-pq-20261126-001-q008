from contextlib import ExitStack
from io import BytesIO
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from strata.relocation.journal import Journal
from strata.relocation.plan import Relocation
from strata.runtime.errors import VaultError
from strata.runtime.media import Media
from strata.runtime.vault import Vault
from support import Clock, manifest, sha


class RelocationScenario(unittest.TestCase):
    def setUp(self):
        self.resources = self.enterContext(ExitStack())
        self.root = Path(self.resources.enter_context(TemporaryDirectory()))
        self.clock = Clock()
        self.vault = Vault(self.root / "source", self.clock)
        self.vault.catalog.create_collection("ridge", 60)

    def relocation(self) -> Relocation:
        return Relocation(self.root / "source", self.root / "target", self.clock)

    def open(self, token, entries, *, parent=0, lifetime=60, collection="ridge"):
        return self.vault.deposits.open(collection, token, parent, lifetime, manifest(entries))

    def upload(self, deposit, data):
        return self.vault.deposits.receive(deposit, sha(data), BytesIO(data))

    def edition(self, token, entries, *, parent=0, collection="ridge"):
        opened = self.open(token, entries, parent=parent, collection=collection)
        source = {sha(part): part for parts in entries.values() for part in parts}
        for part in opened["pending"]:
            self.upload(opened["id"], source[part["digest"]])
        return self.vault.catalog.publish(opened["id"])

    def target_vault(self) -> Vault:
        return Vault(self.root / "target", self.clock)

    def target_media(self) -> Media:
        return Media(self.root / "target" / "objects")

    def obligations(self) -> list[str]:
        with self.vault.db.transaction(write=False) as connection:
            return sorted(row["digest"] for row in connection.execute(
                "SELECT digest FROM relocation_deliveries"))


class Handover(RelocationScenario):
    def test_versions_digests_sessions_and_events_survive_takeover(self):
        first = self.edition("north", {"plate": [b"shared", b"original"]})
        self.vault.custody.hold("ridge", 1, "report-56", "Published appendix")
        second = self.edition("adjusted", {"plate": [b"shared", b"replacement"], "note": []},
                              parent=1)
        session = self.open("field-7", {"scan": [b"p1", b"p2"]}, parent=2)
        self.upload(session["id"], b"p1")

        relocation = self.relocation()
        self.assertEqual(relocation.start()["state"], "copying")
        relocation.sync()
        self.assertTrue(relocation.check()["ready"])
        self.assertEqual(relocation.cutover()["state"], "committed")

        target = self.target_vault()
        rev1 = target.catalog.revision("ridge", 1)
        self.assertEqual((rev1["manifest_sha256"], rev1["published_at"], rev1["retain_until"]),
                         (first["manifest_sha256"], first["published_at"], first["retain_until"]))
        self.assertEqual(rev1["holds"][0]["reference"], "report-56")
        self.assertEqual(target.catalog.revision("ridge", 2)["manifest_sha256"],
                         second["manifest_sha256"])
        self.assertEqual(target.catalog.collection("ridge")["head"], 2)
        checkout = target.delivery.file("ridge", 1, "plate")
        self.assertEqual(checkout.spool.read(), b"sharedoriginal")
        checkout.close()

        resumed = target.deposits.open("ridge", "field-7", 2, 60, manifest({"scan": [b"p1", b"p2"]}))
        self.assertEqual(resumed["id"], session["id"])
        self.assertEqual([part["digest"] for part in resumed["pending"]], [sha(b"p2")])
        target.deposits.receive(resumed["id"], sha(b"p2"), BytesIO(b"p2"))
        self.assertEqual(target.catalog.publish(resumed["id"])["revision"], 3)

        source_events = self.vault.events("ridge", 0, 100)["items"]
        target_events = target.events("ridge", 0, 100)["items"]
        self.assertEqual([event["id"] for event in target_events[:len(source_events)]],
                         [event["id"] for event in source_events])
        self.assertGreater(len(target_events), len(source_events))
        self.assertEqual(self.obligations(), [])
        self.assertTrue(target.audit.check(None, 10)["consistent"])

    def test_changes_between_passes_are_topped_up_in_the_quiet_window(self):
        self.edition("one", {"f": [b"a"]})
        relocation = self.relocation()
        relocation.start()
        relocation.sync()
        self.edition("two", {"f": [b"b"], "g": [b"c"]}, parent=1)
        self.clock.advance(60)
        self.vault.custody.retire("ridge", 1)
        dying = self.open("dying", {"x": [b"z"]}, parent=2)
        self.upload(dying["id"], b"z")
        self.vault.deposits.cancel(dying["id"])
        relocation.sync()
        relocation.cutover()

        target = self.target_vault()
        self.assertEqual(target.catalog.revision("ridge", 1)["state"], "retired")
        self.assertEqual(target.catalog.collection("ridge")["head"], 2)
        self.assertEqual(target.deposits.get(dying["id"])["status"], "canceled")
        self.assertTrue(self.target_media().path(sha(b"b")).is_file())
        # 退役版本独享的字节留在目标端等待新库按保护责任回收
        self.assertEqual(target.custody.mark(10), [sha(b"a")])
        self.assertEqual(target.custody.sweep(10)["bytes"], 1)
        self.assertFalse(self.target_media().path(sha(b"a")).exists())

    def test_expired_session_stays_closed_after_handover(self):
        session = self.open("short", {"f": [b"z"]}, lifetime=60)
        self.upload(session["id"], b"z")
        relocation = self.relocation()
        relocation.start()
        relocation.sync()
        self.clock.advance(60)
        relocation.sync()
        relocation.cutover()
        target = self.target_vault()
        with self.assertRaises(VaultError):
            target.deposits.receive(session["id"], sha(b"z"), BytesIO(b"z"))
        self.assertEqual(target.deposits.expire(10), [session["id"]])

    def test_empty_vault_hands_over(self):
        relocation = self.relocation()
        relocation.start()
        relocation.sync()
        self.assertTrue(relocation.check()["ready"])
        relocation.cutover()
        target = self.target_vault()
        self.assertEqual(target.catalog.collection("ridge")["head"], 0)
        self.assertEqual(target.catalog.revisions("ridge", 0, 10)["items"], [])


class Protection(RelocationScenario):
    def test_obligations_shield_pending_and_delivered_objects_until_commit(self):
        self.edition("one", {"f": [b"keep", b"drop"]})
        self.edition("two", {"g": [b"other"]}, parent=1)
        relocation = self.relocation()
        relocation.start()
        relocation.sync()
        self.clock.advance(60)
        self.vault.custody.retire("ridge", 1)
        self.assertEqual(self.vault.custody.mark(10), [])
        reserved = self.vault.custody.forecast(10)["relocation_reserved"]
        self.assertEqual(reserved, {"count": 2, "bytes": 8})
        relocation.sync()
        self.assertEqual(self.vault.custody.mark(10), [])
        relocation.cutover()
        self.assertEqual(self.obligations(), [])
        self.assertEqual(sorted(self.vault.custody.mark(10)), sorted([sha(b"keep"), sha(b"drop")]))

    def test_marked_and_orphan_bytes_never_arrive_as_usable_archives(self):
        self.edition("live", {"f": [b"good"]})
        pending = self.open("temp", {"f": [b"junk"]}, parent=1)
        self.upload(pending["id"], b"junk")
        self.vault.deposits.cancel(pending["id"])
        self.assertEqual(self.vault.custody.mark(10), [sha(b"junk")])
        self.vault.media.install(sha(b"orphan"), 6, BytesIO(b"orphan"))
        staging = self.vault.media.path(sha(b"good")).parent / (".pending-" + "f" * 32)
        staging.write_bytes(b"partial")

        relocation = self.relocation()
        relocation.start()
        relocation.sync()
        relocation.cutover()

        media = self.target_media()
        self.assertFalse(media.path(sha(b"junk")).exists())
        self.assertFalse(media.path(sha(b"orphan")).exists())
        self.assertTrue(media.path(sha(b"good")).is_file())
        target = self.target_vault()
        with target.db.transaction(write=False) as connection:
            row = connection.execute("SELECT * FROM objects WHERE digest=?",
                                     (sha(b"junk"),)).fetchone()
        self.assertEqual(row["sweep_state"], "marked")
        swept = target.custody.sweep(10)
        self.assertEqual([item["digest"] for item in swept["removed"]], [sha(b"junk")])
        self.assertTrue(target.audit.check(None, 10)["consistent"])

    def test_damaged_source_object_blocks_handover_until_repaired(self):
        self.edition("one", {"f": [b"heal"]})
        relocation = self.relocation()
        relocation.start()
        self.vault.media.path(sha(b"heal")).unlink()
        result = relocation.sync()
        self.assertEqual(result["delivery"]["failed"],
                         [{"digest": sha(b"heal"), "reason": "missing"}])
        incidents = self.vault.integrity.incidents(after=0, limit=5, open_only=True)["items"]
        self.assertEqual(len(incidents), 1)
        self.assertFalse(relocation.check()["ready"])
        with self.assertRaises(VaultError) as blocked:
            relocation.cutover()
        self.assertEqual(blocked.exception.code, "conflict")
        self.vault.integrity.repair(sha(b"heal"), incidents[0]["id"], BytesIO(b"heal"))
        relocation.sync()
        self.assertTrue(relocation.check()["ready"])
        relocation.cutover()
        self.assertTrue(self.target_media().path(sha(b"heal")).is_file())


class Resumption(RelocationScenario):
    def test_interrupted_sync_resumes_with_verified_progress(self):
        self.edition("bulk", {"a": [b"1"], "b": [b"2"], "c": [b"3"]})
        relocation = self.relocation()
        relocation.start()
        first = relocation.sync(max_objects=2)
        self.assertEqual(first["delivery"]["delivered"], 2)
        self.assertEqual(first["delivery"]["remaining"], 1)
        resumed = self.relocation()
        self.assertTrue(resumed.start()["resumed"])
        second = resumed.sync()
        self.assertEqual(second["delivery"]["delivered"], 1)
        self.assertTrue(resumed.check()["ready"])
        resumed.cutover()
        for data in (b"1", b"2", b"3"):
            self.assertTrue(self.target_media().path(sha(data)).is_file())

    def test_start_interrupted_before_journal_identity_can_be_reopened(self):
        relocation = self.relocation()
        with patch.object(Journal, "begin", side_effect=OSError("power loss")):
            with self.assertRaisesRegex(OSError, "power loss"):
                relocation.start()
        again = self.relocation()
        started = again.start()
        self.assertFalse(started["resumed"])
        again.sync()
        self.assertTrue(again.check()["ready"])
        again.cutover()
        self.target_vault()

    def test_suspect_ready_object_reblocks_and_recovers(self):
        self.edition("one", {"f": [b"guard"]})
        self.edition("two", {"g": [b"next"]}, parent=1)
        relocation = self.relocation()
        relocation.start()
        relocation.sync()
        self.target_media().path(sha(b"guard")).write_bytes(b"spoil")
        self.assertEqual(relocation.verify()["suspects"], [sha(b"guard")])
        self.assertFalse(relocation.check()["ready"])
        with self.assertRaises(VaultError):
            relocation.cutover()
        # 源端即使不再引用该对象，迁建确认前也不能回收它
        self.clock.advance(60)
        self.vault.custody.retire("ridge", 1)
        self.assertEqual(self.vault.custody.mark(10), [])
        relocation.sync()
        self.assertEqual(relocation.verify()["suspects"], [])
        self.assertTrue(relocation.check()["ready"])
        relocation.cutover()
        target = self.target_vault()
        self.assertTrue(self.target_media().path(sha(b"guard")).is_file())
        checkout = target.delivery.file("ridge", 2, "g")
        self.assertEqual(checkout.spool.read(), b"next")
        checkout.close()

    def test_cutover_is_idempotent_when_interrupted_before_journal_commit(self):
        self.edition("one", {"f": [b"x"]})
        relocation = self.relocation()
        relocation.start()
        relocation.sync()
        with patch.object(Journal, "set_state", side_effect=OSError("power loss")):
            with self.assertRaisesRegex(OSError, "power loss"):
                relocation.cutover()
        again = self.relocation()
        self.assertEqual(again.cutover()["state"], "committed")
        committed = [event for event in self.vault.events(None, 0, 100)["items"]
                     if event["kind"] == "relocation_committed"]
        self.assertEqual(len(committed), 1)
        self.assertEqual(again.cutover()["idempotent"], True)
        self.target_vault()

    def test_target_refuses_service_until_handover_and_after_abort(self):
        self.edition("one", {"f": [b"x"]})
        relocation = self.relocation()
        relocation.start()
        with self.assertRaises(VaultError) as refused:
            self.target_vault()
        self.assertEqual(refused.exception.code, "storage_unavailable")
        relocation.sync()
        relocation.cutover()
        self.target_vault()

        other = Relocation(self.root / "source", self.root / "discarded", self.clock)
        other.start()
        other.sync()
        other.abort()
        self.assertEqual(self.obligations(), [])
        with self.assertRaises(VaultError):
            Vault(self.root / "discarded", self.clock)


class Oversight(RelocationScenario):
    def test_status_distinguishes_verified_pending_and_readiness(self):
        self.edition("one", {"a": [b"11"], "b": [b"22"]})
        relocation = self.relocation()
        relocation.start()
        status = relocation.status()
        self.assertEqual(status["state"], "copying")
        self.assertFalse(status["handover"]["ready"])
        self.assertEqual(status["handover"]["objects"]["pending"], 2)
        self.assertEqual(status["verified_at_target"]["ready"], {"count": 0, "bytes": 0})
        relocation.sync()
        status = relocation.status()
        self.assertTrue(status["handover"]["ready"])
        self.assertEqual(status["verified_at_target"]["ready"], {"count": 2, "bytes": 4})
        self.assertEqual(status["source_obligations"], {"count": 2, "bytes": 4})
        self.edition("two", {"c": [b"33"]}, parent=1)
        status = relocation.status()
        self.assertFalse(status["handover"]["ready"])
        blockers = status["handover"]["blockers"]
        self.assertIn("revisions", {blocker["table"] for blocker in blockers})
        relocation.sync()
        self.assertTrue(relocation.status()["handover"]["ready"])

    def test_retention_and_reclaim_responsibilities_continue_at_target(self):
        self.edition("one", {"f": [b"a"]})
        self.vault.custody.hold("ridge", 1, "ref", "research report")
        self.edition("two", {"f": [b"b"]}, parent=1)
        relocation = self.relocation()
        relocation.start()
        relocation.sync()
        relocation.cutover()
        target = self.target_vault()
        with self.assertRaises(VaultError) as caught:
            target.custody.retire("ridge", 1)
        self.assertEqual(caught.exception.details["blockers"], ["retention", "active_holds"])
        target.custody.release("ridge", 1, "ref")
        self.clock.advance(60)
        target.custody.retire("ridge", 1)
        self.assertEqual(target.custody.mark(10), [sha(b"a")])
        self.assertEqual(target.custody.sweep(10)["bytes"], 1)
        self.assertTrue(target.audit.check(None, 10)["consistent"])
