"""Проверки на искусственных данных. Облако и рабочие каталоги не используются."""
import hashlib
import io
import gzip
import json
from pathlib import Path
import sqlite3
import tarfile
import tempfile
import unittest
from unittest.mock import Mock, patch
from contextlib import closing

import cloud_archive as cloud
import make_snapshot as pack
import restore_check as check


class BackupTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.run = "20261228T010203Z-" + "1"*32

    def test_sanitize_memory_only_original_retained(self):
        path = self.root/"state.sqlite"
        with closing(sqlite3.connect(path)) as db:
            db.executescript("""PRAGMA journal_mode=WAL;
                CREATE TABLE kv(key TEXT PRIMARY KEY, value BLOB);
                CREATE TABLE identity(region TEXT);
                INSERT INTO identity VALUES ('tyumen');
                CREATE TABLE requests(k TEXT);
                CREATE TABLE jobs(k TEXT);""")
            db.executemany("INSERT INTO kv VALUES (?,?)", [
                ("profile:abc", b'{"feed_token":"example-feed-token","watchlist":[1]}'),
                ("calfeed:example-feed-token", b"abc"),
                ("paircode:000111", b"abc"),
                ("sub:abc",b'{"auth":"dummy-credential"}'),
                ("admin:journal",b'{"items":[{"endpoint":"sample-private-endpoint"}]}')])
            db.commit()
            with self.assertRaises(ValueError):
                pack.sanitize_db(db,"tyumen")
            with self.assertRaises(ValueError):
                pack.api_snapshot(path,transform=lambda c:pack.sanitize_db(c,"hmao"))
            blob = pack.api_snapshot(path,transform=lambda c:pack.sanitize_db(c,"tyumen"))
            self.assertEqual(db.execute("select count(*) from kv").fetchone()[0],5)
            self.assertIn(b"example-feed-token",db.execute(
                "select value from kv where key='profile:abc'").fetchone()[0])
        for item in [b'example-feed-token',b'dummy-credential',b'sample-private-endpoint',b'000111']:
            self.assertNotIn(item,blob)
        recovered = self.root/"copy"
        recovered.write_bytes(blob)
        with closing(sqlite3.connect(recovered.as_uri()+"?mode=ro&immutable=1",uri=True)) as db:
            self.assertEqual(db.execute("pragma integrity_check").fetchall(),[("ok",)])
            self.assertEqual(json.loads(db.execute(
                "select value from kv where key='profile:abc'").fetchone()[0]),{"watchlist":[1]})

    def test_split_secret_and_unsafe_paths_blocked(self):
        f=pack.Reader(io.BytesIO(b'-----BEGIN PRIV'+b'ATE KEY-----'))
        f.read(15)
        with self.assertRaises(ValueError):
            f.read(100)
        for path in ("/abs","../bad","a/../b","a//b","a\\b",""):
            for safe in (pack.safe,check.safe):
                with self.assertRaises(ValueError):
                    safe(path)

    def fake_publish(self, payload=b"age-encryption.org/v1\n"+b"a"*2000):
        folder = self.root.resolve()/self.run
        folder.mkdir()
        file = folder/"data.tar.gz.age"
        file.write_bytes(payload)
        file.chmod(0o600)
        digest = hashlib.sha256(payload).hexdigest()
        record = {"run":self.run,"objects":{"data":{"bytes":len(payload),"sha256":digest}}}
        (folder/"ready.json").write_text(json.dumps(record))
        api = Mock(spec=["get_paginator","list_objects_v2","put_object"])
        api.get_paginator.return_value.paginate.return_value = [{"IsTruncated":False}]
        api.list_objects_v2.return_value = {"KeyCount":0, "IsTruncated":False}
        override = patch.object(cloud,"OUT",folder.parent)
        override.start()
        self.addCleanup(override.stop)
        return api,digest,file

    def test_upload_and_reject_same_name(self):
        api,digest,file = self.fake_publish()
        def receive(**params):
            self.assertEqual(params["Body"].read(),file.read_bytes())
            self.assertEqual(params["Bucket"],"<SBERSUD_BUCKET>")
            self.assertEqual(params["Metadata"]["sha256"],digest)
            self.assertEqual(params["StorageClass"],"STANDARD")
            self.assertEqual(params["Key"],cloud.object_name(self.run))
        api.put_object.side_effect = receive
        self.assertEqual(cloud.publish(api,self.run,digest)["uploaded"],file.stat().st_size)
        for listing in ({"KeyCount":1,"IsTruncated":False}, {"KeyCount":0},
                        {"Contents":[{}],"IsTruncated":False,"KeyCount":0}):
            api.list_objects_v2.return_value = listing
            with self.assertRaises(ValueError):
                cloud.publish(api,self.run,digest)
        api.put_object.assert_called_once()

    def test_upload_rejects_budget_and_partial_inventory(self):
        api,digest,_ = self.fake_publish()
        for pages in ([], [{"IsTruncated":True}], [{"IsTruncated":False,"Uploads":[{}]}],
                      [{"IsTruncated":False,"Versions":[{"Size":13999999990}]}]):
            api.get_paginator.return_value.paginate.return_value = pages
            with self.assertRaises(ValueError):
                cloud.publish(api,self.run,digest)
        api.put_object.assert_not_called()

    def test_upload_rejects_plaintext(self):
        api,digest,_ = self.fake_publish(b"offline"*400)
        with self.assertRaisesRegex(ValueError,"not-encrypted"):
            cloud.publish(api,self.run,digest)
        api.put_object.assert_not_called()

    def test_upload_rejects_changed_file_or_digest(self):
        api,digest,file = self.fake_publish()
        with self.assertRaises(ValueError):
            cloud.publish(api,self.run,"1"*64)
        file.write_bytes(file.read_bytes()[:-1]+b"b")
        with self.assertRaises(ValueError):
            cloud.publish(api,self.run,digest)
        api.put_object.assert_not_called()

    def test_download_must_match_trusted_mac_digest(self):
        api=Mock()
        data=b"-"*3210
        digest=hashlib.sha256(data).hexdigest()
        for buf in [data,b"1"+data[1:],data[:-10]]:
            api.get_object.return_value={"ContentLength":len(data),"Metadata":{"sha256":digest},
                                        "Body":io.BytesIO(buf)}
            out=io.BytesIO()
            if data==buf:
                cloud.fetch(api,self.run,digest,len(data),out)
                self.assertEqual(out.getvalue(),data)
            else:
                with self.assertRaises(ValueError):
                    cloud.fetch(api,self.run,digest,len(data),out)
        with self.assertRaises(ValueError):
            cloud.object_name(self.run+"/../x")

    def test_roundtrip_and_manifest(self):
        buf=io.BytesIO()
        with tarfile.open(fileobj=buf,mode="w:gz") as tar:
            snap=pack.Snapshot(tar,"data",self.run)
            snap.meta["regions"]={r:{} for r in check.REGIONS}
            snap.put("common/unit",io.BytesIO(b"unit"),4)
            digest=snap.finish()
        rec=dict(manifest=digest,regions=snap.meta["regions"],files=1)
        target=self.root/"good"
        check.extract(io.BytesIO(buf.getvalue()),target,rec)
        self.assertEqual((target/"common/unit").read_bytes(),b"unit")
        with self.assertRaises(FileExistsError):
            check.extract(io.BytesIO(buf.getvalue()),target,rec)
        with self.assertRaises(ValueError):
            check.extract(io.BytesIO(buf.getvalue()),self.root/"invalid",dict(rec,manifest="0"*64))
        with self.assertRaises((EOFError,tarfile.TarError,OSError)):
            check.extract(io.BytesIO(buf.getvalue()[:-6]),self.root/"cut",rec)

    def test_index_checks_court_and_site_content(self):
        data = self.root/"data"
        data.mkdir()
        index = {"source_hashes": {}}
        for group,name in (("main","cases.json"),("bank","cases_bank.json")):
            sample = {"cases":[{"id":"same","first_instance":{
                "court_domain":court,"case_number":"example"}} for court in ("one","two")]}
            (data/name).write_text(json.dumps(sample))
            index[group]=sample
            index["source_hashes"][name]=check.sha(data/name)
        self.assertEqual(check.check_index(index,self.root),{"main":2,"bank":2})
        index["bank"]["cases"].reverse()
        with self.assertRaisesRegex(ValueError, "index-cases"):
            check.check_index(index,self.root)
        index["bank"]["cases"].reverse()
        (data/"cases.json").write_text("{}")
        with self.assertRaisesRegex(ValueError, "index-source"):
            check.check_index(index,self.root)

    def test_reject_private_payload_in_recovered_files(self):
        forbidden = self.root/"s3.json"
        forbidden.write_bytes(b"{}")
        with self.assertRaisesRegex(ValueError, "excluded-file"):
            check.check_payload(forbidden)
        f = self.root/"restored.data"
        f.write_bytes(b"canary")
        self.assertEqual(check.check_payload(f),check.sha(f))
        for payload in [b"-----BEGIN EC PRIVATE KEY-----", b"sk-or-v1-"+b"x"*48,
                        b'{"feed_token":"'+b"a"*30+b'"}']:
            f.write_bytes(b"."*(524288-9)+payload)
            with self.assertRaisesRegex(ValueError, "private-material"):
                check.check_payload(f)

    def test_path_is_not_a_credential(self):
        f = self.root/"help.md"
        f.write_bytes(b"https://example.invalid/omsk-"+b"normal-article-title-"*3)
        self.assertEqual(check.check_payload(f),check.sha(f))
        f.write_bytes(b"Authorization: Bearer sk-"+b"Ae09"*12)
        with self.assertRaisesRegex(ValueError, "private-material"):
            check.check_payload(f)

    def test_exact_tar_padding_including_new_record(self):
        buf = io.BytesIO()
        with tarfile.open(fileobj=buf,mode="w") as tf:
            snap = pack.Snapshot(tf,"data",self.run)
            snap.meta["regions"] = {r:{} for r in check.REGIONS}
            data = b"a"*8192
            snap.put("common/test",io.BytesIO(data),len(data))
            digest = snap.finish()
            # Если снимок заканчивается в последнем блоке, tar добавляет запись.
            self.assertEqual(tf.offset,tarfile.RECORDSIZE-tarfile.BLOCKSIZE)
        rec=dict(manifest=digest,regions=snap.meta["regions"],files=1)
        payload = buf.getvalue()
        check.extract(io.BytesIO(gzip.compress(payload)),self.root/"okay",rec)
        for i,item in enumerate([payload[:-1],payload+b"\x00",payload[:-1]+b"x",
                                 payload[:tarfile.RECORDSIZE]]):
            with self.assertRaisesRegex(ValueError,"trailing-data"):
                check.extract(io.BytesIO(gzip.compress(item)),self.root/str(i),rec)

    def test_appeal_only_case_matches_empty_first_instance_not_wrong_court(self):
        data = self.root/"data"
        data.mkdir()
        index = {"source_hashes": {}}
        for group,name in (("main","cases.json"),("bank","cases_bank.json")):
            sample = {"cases":[{"id":"case","first_instance":None,
                                "appeal":{"court_domain":"one","case_number":"ab"}}]}
            (data/name).write_text(json.dumps(sample))
            sample["cases"][0]["first_instance"] = {}
            index[group] = sample
            index["source_hashes"][name] = check.sha(data/name)
        self.assertEqual(check.check_index(index,self.root),{"main":1,"bank":1})
        index["main"]["cases"][0]["appeal"]["court_domain"] = "two"
        with self.assertRaisesRegex(ValueError,"index-cases"):
            check.check_index(index,self.root)
        index["main"]["cases"][0].pop("appeal")
        with self.assertRaisesRegex(ValueError,"missing-instance"):
            check.check_index(index,self.root)

    def test_never_extract_links(self):
        buf=io.BytesIO()
        with tarfile.open(fileobj=buf,mode='w:gz') as tf:
            info=tarfile.TarInfo("common/link")
            info.type=tarfile.SYMTYPE
            info.linkname="../outside"
            tf.addfile(info)
        with self.assertRaises(ValueError):
            check.extract(io.BytesIO(buf.getvalue()),self.root/"bad",{})

    def test_historical_send_skips_confirmed_parts(self):
        funcs=check.selected_functions(Path(__file__).resolve().parents[3])
        data={"parts":["fake"],"receipts":[{"ok":True}]}
        self.assertTrue(funcs.deliver_parts(self.root,data))
        self.assertFalse((self.root/"telegram.json").exists())
        with self.assertRaises(RuntimeError):
            funcs.deliver_parts(self.root,{"parts":["fake"],"receipts":[{}]})


if __name__=="__main__":
    unittest.main()
