"""Тестирование обмена с имитацией Object Storage без сети и ключей."""
import io
import tempfile
import unittest
import uuid
from pathlib import Path
from unittest.mock import Mock
from cloud_check import BUCKET, credentials, deny_deletion, probe


def fake_s3():
    api = Mock(spec=["get_paginator", "list_objects_v2", "put_object", "get_object"])
    api.get_paginator.return_value.paginate.return_value = [{"IsTruncated": False}]
    api.list_objects_v2.return_value = {"KeyCount": 0}
    def read(**params):
        uploaded = api.put_object.call_args.kwargs
        return {"Body": io.BytesIO(uploaded["Body"]), "ContentLength": len(uploaded["Body"]),
                "Metadata": uploaded["Metadata"]}
    api.get_object.side_effect = read
    return api


class CloudTests(unittest.TestCase):
    def test_policy_is_deny_only_and_tied_to_one_account(self):
        tenant, service = str(uuid.uuid4()), str(uuid.uuid4())
        rule, = deny_deletion(tenant, service)["Statement"]
        self.assertEqual(rule["Effect"], "Deny")
        self.assertEqual(rule["Action"], "s3:Delete*")
        self.assertEqual(rule["Principal"]["AWS"],
                         "arn:aws:iam::" + tenant + ":service_account/" + service)
        self.assertEqual(set(rule["Resource"]), {"arn:aws:s3:::" + BUCKET,
                                                 "arn:aws:s3:::" + BUCKET + "/*"})
        with self.assertRaises(ValueError):
            deny_deletion(tenant, "*")

    def test_only_synthetic_bytes_are_sent(self):
        api = fake_s3()
        result = probe(api)
        self.assertTrue(result["verified"])
        put = api.put_object.call_args.kwargs
        self.assertEqual((put["Bucket"], put["StorageClass"], len(put["Body"])),
                         (BUCKET, "STANDARD", 256))
        self.assertTrue(put["Key"].startswith("checks/"))
        self.assertNotIn("ACL", put)
        api.put_object.assert_called_once()

    def test_failed_readback(self):
        api = fake_s3()
        api.get_object.side_effect = None
        api.get_object.return_value = {"Body": io.BytesIO(b"short"), "ContentLength": 5}
        with self.assertRaises(ValueError):
            probe(api)

    def test_over_limit_and_incomplete_list_stop_writes(self):
        for pages in [[], [{"IsTruncated": True}], [{}],
                      [{"IsTruncated": False, "Uploads": [{}]}],
                      [{"IsTruncated": True, "Versions": [{"Size": 8000000000}]},
                       {"IsTruncated": False, "Versions": [{"Size": 6000000000}]}]]:
            api = fake_s3()
            api.get_paginator.return_value.paginate.return_value = pages
            with self.assertRaises(ValueError):
                probe(api)
            api.put_object.assert_not_called()

    def test_will_not_overwrite_existing_key(self):
        api = fake_s3()
        api.list_objects_v2.return_value = {"KeyCount": 1}
        with self.assertRaises(ValueError):
            probe(api)
        api.put_object.assert_not_called()

    def test_insecure_permissions_rejected(self):
        with tempfile.TemporaryDirectory() as temp:
            f = Path(temp) / "example.json"
            f.write_text("{}")
            f.chmod(0o644)
            with self.assertRaises(PermissionError):
                credentials(f)


if __name__ == "__main__":
    unittest.main()
