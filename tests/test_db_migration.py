import sqlite3
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase

import core.db as db


class LegacySchemaMigrationTests(TestCase):
    def test_init_db_adds_city_to_legacy_ip_history(self):
        with TemporaryDirectory() as directory:
            original = db.METRICS_DB_PATH
            path = Path(directory) / "metrics.db"
            try:
                db.METRICS_DB_PATH = path
                # Simulate the pre-PR schema that produced
                # "no such column: city" on every dashboard poll.
                connection = sqlite3.connect(str(path))
                connection.execute(
                    "CREATE TABLE ip_history ("
                    "id INTEGER PRIMARY KEY AUTOINCREMENT,"
                    "timestamp DATETIME DEFAULT CURRENT_TIMESTAMP,"
                    "ip TEXT NOT NULL,"
                    "country TEXT,"
                    "flag TEXT)"
                )
                connection.execute(
                    "INSERT INTO ip_history (ip, country, flag) VALUES (?, ?, ?)",
                    ("1.2.3.4", "Test", "🏳"),
                )
                connection.commit()
                connection.close()

                db.init_db()

                columns = {
                    row[1]
                    for row in db.db_fetchall("PRAGMA table_info(ip_history)")
                }
                self.assertIn("city", columns)
                # Existing rows must survive the migration.
                rows = db.get_recent_ips(10)
                self.assertEqual(rows[0]["ip"], "1.2.3.4")
                self.assertIsNone(rows[0]["city"])

                # The migrated column is usable by the current writer.
                db.record_ip("5.6.7.8", country="X", city="Istanbul", flag="🇹🇷")
                self.assertEqual(db.get_recent_ips(1)[0]["city"], "Istanbul")
            finally:
                db.METRICS_DB_PATH = original
