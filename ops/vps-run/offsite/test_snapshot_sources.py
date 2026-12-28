"""Проверки на синтетических данных, включая незаписанные страницы WAL."""
from contextlib import closing
import json
import os
from pathlib import Path
import sqlite3
import tempfile
import unittest

from snapshot_sources import REGIONS, api_snapshot, capture_window, checked_files


class SnapshotTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)

    def test_wal_reopened_without_source_and_uncommitted_rows_excluded(self):
        source = self.root / "state.sqlite"
        with closing(sqlite3.connect(source)) as db:
            self.assertEqual(db.execute("PRAGMA journal_mode=WAL").fetchone()[0], "wal")
            db.execute("PRAGMA wal_autocheckpoint=0")
            db.execute("CREATE TABLE messages(v INTEGER PRIMARY KEY)")
            db.execute("INSERT INTO messages VALUES (1)")
            db.commit()
            db.execute("INSERT INTO messages VALUES (2)")
            self.assertGreater((self.root / "state.sqlite-wal").stat().st_size, 0)
            recovered = self.root / "standalone.sqlite"
            recovered.write_bytes(api_snapshot(source))
            with closing(sqlite3.connect(recovered.as_uri() + "?mode=ro", uri=True)) as copy:
                self.assertEqual(copy.execute("SELECT * FROM messages").fetchall(), [(1,)])
                self.assertEqual(copy.execute("PRAGMA integrity_check").fetchone(), ("ok",))
            self.assertEqual(db.execute("SELECT count(*) FROM messages").fetchone(), (2,))
            with self.assertRaises(RuntimeError):
                api_snapshot(source, max_bytes=1)
            with self.assertRaises(RuntimeError):
                api_snapshot(source, seconds=-1)

    def test_invalid_database_refused(self):
        dbfile = self.root / "nonexistent"
        with self.assertRaises(ValueError):
            api_snapshot(dbfile)
        self.assertFalse(dbfile.exists())
        dbfile.write_bytes(b"invalid database")
        with self.assertRaises(sqlite3.DatabaseError):
            api_snapshot(dbfile)

    def test_orphan_refused(self):
        dbfile = self.root / "broken.sqlite"
        with closing(sqlite3.connect(dbfile)) as db:
            db.execute("PRAGMA foreign_keys=OFF")
            db.executescript("CREATE TABLE p(v INTEGER PRIMARY KEY);"
                             "CREATE TABLE c(v REFERENCES p(v)); INSERT INTO c VALUES (5);")
            with self.assertRaises(ValueError):
                api_snapshot(dbfile)

    def test_busy_region_skipped_without_claiming_or_releasing_lock(self):
        repo = self.root / REGIONS["tyumen"]
        run = repo / "ops/mac-local-run"
        lock = run / ".run.lock"
        lock.mkdir(parents=True)
        with self.assertRaises(RuntimeError), capture_window(self.root, "tyumen"):
            self.fail("Нельзя читать занятый регион")
        self.assertTrue(lock.is_dir())

    def test_reject_snapshot_when_region_changes(self):
        repo = self.root / REGIONS["tyumen"]
        run = repo / "ops/mac-local-run"
        run.mkdir(parents=True)
        data = repo / "data"
        data.mkdir()
        passport = repo / ".program-release.json"
        passport.write_text(json.dumps({"region": "tyumen"}))
        for name in ("cases", "cases_bank", "cases_bank_events", "cases_archive",
                     "cases_bank_archive", "last_digest"):
            (data / (name + ".json")).write_text("{}")
        with capture_window(self.root, "tyumen") as files:
            self.assertEqual(len(files), 6)
            self.assertFalse((run / ".run.lock").exists())
        with self.assertRaises(RuntimeError), capture_window(self.root, "tyumen"):
            (data / ".new-queue").write_text("[]")
        with self.assertRaises(RuntimeError), capture_window(self.root, "tyumen"):
            next_release = repo / ".next"
            next_release.write_bytes(passport.read_bytes())
            next_release.replace(passport)
        with self.assertRaises(RuntimeError), capture_window(self.root, "tyumen"):
            lock = run / ".run.lock"
            lock.mkdir()
            lock.rmdir()
            # Учитываем файловые системы с грубой точностью времени.
            os.utime(run, (100, 100))
        with self.assertRaises(RuntimeError), capture_window(self.root, "tyumen"):
            lock.mkdir()
        self.assertTrue(lock.is_dir())

    def test_isolation_and_inventory(self):
        repo = self.root / REGIONS["tyumen"]
        data = repo / "data"
        data.mkdir(parents=True)
        for name in ("cases", "cases_bank", "cases_bank_events", "cases_archive",
                     "cases_bank_archive", "last_digest", ".act_summaries.pending",
                     "cases_archive_2025"):
            (data / (name + ".json")).write_text("{}")
        passport = repo / ".program-release.json"
        passport.write_text(json.dumps({"region": "hmao"}))
        with self.assertRaises(ValueError):
            checked_files(self.root, "tyumen")
        passport.write_text(json.dumps({"region": "tyumen"}))
        result = checked_files(self.root, "tyumen")
        self.assertEqual(len(result), 8)
        self.assertIn(".act_summaries.pending.json", result)
        self.assertIn("cases_archive_2025.json", result)
        (data / "outside").symlink_to(passport)
        with self.assertRaises(ValueError):
            checked_files(self.root, "tyumen")
        (data / "outside").unlink()
        (data / "cases_bank_events.json").unlink()
        with self.assertRaises(ValueError):
            checked_files(self.root, "tyumen")


if __name__ == "__main__":
    unittest.main()
