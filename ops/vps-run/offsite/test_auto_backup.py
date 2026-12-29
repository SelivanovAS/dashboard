"""Изолированные проверки ночного запуска. Без облака, служебных ключей и сервера."""
from contextlib import redirect_stdout
import datetime as dt
import hashlib
import io
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import auto_backup as a


class Bucket:
    def __init__(self):
        self.data = {a.PROTECTED: (154634788, {"sha256":a.FIRST_HASH}, None)}
        self.puts = 0
        self.gets = []
        self.break_after_put = False
        self.corrupt_get = False
        self.parts = False

    def list_object_versions(self, **kwargs):
        return {"IsTruncated":False,"Versions":[
            {"Key":k, "Size":v[0], "StorageClass":"STANDARD", "VersionId":"null", "IsLatest":True}
            for k,v in self.data.items()]}

    def list_multipart_uploads(self, **kwargs):
        return {"IsTruncated":False, "Uploads":[{}] if self.parts else []}

    def head_object(self, Key, **kwargs):
        size, meta, part = self.data[Key]
        return {"Metadata":meta,"ContentLength":size}

    def get_object(self, Key, **kwargs):
        self.gets.append(Key)
        part = self.data[Key][2]
        if self.corrupt_get:
            part = b"X"+part[1:]
        return dict(self.head_object(Key), Body=io.BytesIO(part))

    def put_object(self, Key, Body, ContentLength, Metadata, **kwargs):
        assert Key.startswith(a.PRE) and kwargs["Bucket"]==a.BUCKET
        assert kwargs["StorageClass"] == "STANDARD" and "ACL" not in kwargs
        self.puts += 1
        self.data[Key] = (ContentLength, Metadata, Body.read())
        if self.break_after_put:
            raise TimeoutError()


class Tests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        p = patch.object(a,"ROOT",self.root)
        p.start()
        self.addCleanup(p.stop)
        self.policy = {"start":"2026-12-29", "rotate":True,"cloud":True,"recipient":"mock",
                       "limit":a.MAX_TOTAL}
        self.api = Bucket()

    def make(self, day):
        run = day.strftime("%Y%m%dT080000Z-") + "a"*32
        folder = self.root/run
        folder.mkdir(mode=0o700)
        with (folder/a.FILE).open("xb") as f:
            f.write(b"age-encryption.org/v1\n")
            f.truncate(20000100)
        (folder/a.FILE).chmod(0o600)
        info = dict(files=3072,bytes=20000100,sha256=a.pack.hashed(folder/a.FILE),
                    manifest="c"*64,regions={k:{} for k in a.pack.REGIONS})
        a.write(folder/"ready.json", dict(run=run,objects={"data":info},recipient="mock"))
        return folder

    def test_all_tiers_reserved_before_first_upload(self):
        # 1 февраля открывает новый месяц и неделю. Места хватает только на два файла.
        folder = self.make(dt.date(2027,2,1))
        with self.assertRaisesRegex(ValueError,"quota"):
            a.transfer(self.api,folder,dict(self.policy,limit=200_000_000))
        self.assertEqual(self.api.puts,0)
        with redirect_stdout(io.StringIO()):
            a.transfer(self.api,folder,self.policy)
        self.assertEqual(self.api.puts,3)
        self.assertEqual(len(self.api.gets),3)
        self.assertEqual(a.pending(),[])

    def test_clock(self):
        self.assertEqual(a.date_of("20261229T223000Z-"+"b"*32),dt.date(2026,12,30))

    def test_three_years_with_skipped_days_and_rotations(self):
        ledger={}
        start=dt.date.fromisoformat(self.policy["start"])
        for i in range(1100):
            if i % 17 == 1:
                continue
            day=start+dt.timedelta(days=i)
            todo=list(a.plan(ledger, day,self.policy))
            self.assertTrue(todo[0][0].startswith(a.PRE+"daily/"))
            for key,previous in todo:
                self.assertNotEqual(key,previous)
                if key in ledger:
                    prefix=key.rsplit("/",1)[0]+"/"
                    others=[v["run"] for k,v in ledger.items() if k.startswith(prefix)]
                    self.assertEqual(ledger[key]["run"],min(others))
                    self.assertEqual(ledger[previous]["run"],max(others))
                ledger[key]={"run":day.strftime("%Y%m%dT100000Z-")+"1"*32}
            self.assertEqual(list(a.plan(ledger, day,self.policy)),[])
            self.assertLessEqual(len(ledger),34)
        self.assertEqual(len(ledger),34)
        self.assertNotIn(a.PROTECTED,ledger)
        with self.assertRaisesRegex(ValueError,"rotation-disabled"):
            list(a.plan(ledger,day+dt.timedelta(days=1),dict(self.policy,rotate=False)))

    def test_space(self):
        with self.assertRaises(ValueError):
            a.budget({"existing":7_900_000_000},150_000_000,8_000_000_000)
        with self.assertRaises(ValueError):
            a.budget({},150_000_000,8_000_000_001)
        self.api.parts=True
        with self.assertRaises(ValueError):
            a.inventory(self.api)
        self.api.parts=False
        v = self.api.list_object_versions()
        for field,value in (("VersionId","other"),("IsLatest",False),("StorageClass","COLD")):
            bad = dict(v["Versions"][0])
            bad[field] = value
            with patch.object(self.api,"list_object_versions",return_value=dict(v,Versions=[bad])):
                with self.assertRaises(ValueError):
                    a.inventory(self.api)

    def test_fail_closed(self):
        folder = self.make(dt.date(2026,12,29))
        for change in ({"cloud":False},{"limit":160_000_000},{"recipient":"unknown"}):
            with self.assertRaises(ValueError):
                a.transfer(self.api,folder,dict(self.policy,**change))
        self.api.data[a.object_key("daily",0)] = (1024,{},b"unknown")
        with self.assertRaises(ValueError):
            a.transfer(self.api,folder,self.policy)
        self.assertEqual(self.api.puts,0)

    def test_lost_reply_no_duplicate(self):
        day=dt.date(2026,12,29)
        folder=self.make(day)
        self.api.break_after_put=True
        with self.assertRaises(TimeoutError):
            a.transfer(self.api,folder,self.policy)
        self.assertEqual(a.pending(),[folder])
        self.api.corrupt_get=True
        with self.assertRaisesRegex(ValueError,"readback"):
            a.transfer(self.api,folder,self.policy)
        self.assertEqual(a.pending(),[folder])
        self.api.corrupt_get=False
        with redirect_stdout(io.StringIO()):
            a.transfer(self.api,folder,self.policy)
            a.transfer(self.api,folder,self.policy)
        self.assertEqual(a.pending(),[])
        self.assertEqual(self.api.puts,1)

    def test_previous_must_be_readable(self):
        today=dt.date(2026,12,29)
        with patch.dict(a.TIERS,{"daily":2}),redirect_stdout(io.StringIO()):
            for i in range(2):
                a.transfer(self.api,self.make(today+dt.timedelta(days=i)),self.policy)
            folder=self.make(today+dt.timedelta(days=2))
            self.api.corrupt_get=True
            with self.assertRaisesRegex(ValueError,"readback"):
                a.transfer(self.api,folder,self.policy)
            self.assertEqual(self.api.puts,2)
            self.assertEqual(self.api.gets[-1],a.object_key("daily",1))
            self.api.corrupt_get=False
            a.transfer(self.api,folder,self.policy)
            self.assertEqual(self.api.puts,3)
            old=self.make(today+dt.timedelta(days=3))
            a.trim()
            self.assertEqual(sum((p/a.FILE).exists() for p in a.folders()),3)
            self.assertTrue((old/a.FILE).exists())

    def test_credential_before_cloud(self):
        for raw in [b"sk-or-v1-"+b"1"*60,b'{"password":"'+b"x"*20+b'"}']:
            r=a.pack.Reader(io.BytesIO(raw))
            r.read(9)
            with self.assertRaises(ValueError):
                r.read(100)

    def test_busy(self):
        with patch.object(a.subprocess,"check_output", return_value=b"active\n"+5*b"inactive\n"):
            with self.assertRaisesRegex(ValueError,"workers-busy"):
                a.quiet()


if __name__ == "__main__":
    unittest.main()
