import datetime as dt
import hashlib
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch, Mock
import backup_watch as w


class Monitor(unittest.TestCase):
    def test_alert_only_private_matching(self):
        cfg = {"token":"fake","chat_id":"123"}
        pin = hashlib.sha256(b"123").hexdigest()
        with patch.object(w,"post") as post:
            with self.assertRaises(ValueError):
                w.send(cfg,"mismatch","test")
            post.assert_not_called()
            post.return_value={"type":"group","id":123}
            with self.assertRaises(ValueError):
                w.send(cfg,pin,"test")
            self.assertEqual(post.call_count,1)
            post.side_effect=[{"type":"private","id":123},{"chat":{"id":123},"message_id":1}]
            w.send(cfg,pin,"test")
            self.assertEqual(post.call_count,3)

    def test_stale_and_quota(self):
        with tempfile.TemporaryDirectory() as temp, patch.object(w.backup,"ROOT",Path(temp)), \
                patch.object(w.shutil,"disk_usage",return_value=Mock(free=9000000000)), \
                patch.object(w.subprocess,"run",return_value=Mock(returncode=0)):
            pol = {"start":"2026-12-29"}
            morning = dt.datetime(2026,12,29,5,35,tzinfo=w.backup.LOCAL)
            self.assertEqual(w.problems(pol,morning),["missing"])
            run="20261228T223200Z-"+"a"*32
            folder=Path(temp)/run
            folder.mkdir()
            (folder/w.backup.FILE).write_bytes(b"x")
            (folder/w.backup.FILE).chmod(0o600)
            w.backup.write(folder/"verified.json",{"run":run,"warning":True,"slots":["daily"],
                "verified":morning.isoformat(),"bytes":1})
            local = dict(pol,cloud=False)
            w.backup.write(folder/"ready.json",{"objects":{"data":{"sha256":hashlib.sha256(b"x").hexdigest()}}})
            self.assertEqual(w.problems(local,morning),["local"])
            (folder/w.backup.FILE).write_bytes(b"y")
            self.assertEqual(w.problems(local,morning),["local","missing"])
            self.assertEqual(w.problems(pol,morning),["quota"])
            self.assertEqual(w.problems(pol,morning+dt.timedelta(hours=26)),["missing","quota"])
