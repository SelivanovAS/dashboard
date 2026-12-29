"""Публикация одного проверенного зашифрованного снимка и скачивание из Cloud.ru."""
import argparse
import hashlib
import json
import os
import re
import stat
import sys
from pathlib import Path
from contextlib import closing

sys.path.insert(0, str(Path(__file__).resolve().parent))
from cloud_check import BUCKET, client, check_space
from make_snapshot import OUT, LIMIT, hashed, require

ACCESS = "/etc/sbersud-offsite/s3.json"


def object_name(run):
    require(re.fullmatch(r"[0-9]{8}T[0-9]{6}Z-[0-9a-f]{32}", run), "run")
    return "snapshots/v1/" + run + "/data.tar.gz.age"


def publish(api, run, expected):
    key = object_name(run)
    root = OUT / run
    require(root.resolve() == root, "root")
    record = json.loads((root / "ready.json").read_bytes())
    require(record["run"] == run and set(record["objects"]) == {"data"}, "incomplete")
    rec = record["objects"]["data"]
    f = root / "data.tar.gz.age"
    st = f.lstat()
    require(stat.S_ISREG(st.st_mode) and st.st_nlink == 1 and st.st_uid == os.geteuid()
            and not st.st_mode & 0o077 and 1600 < st.st_size == rec["bytes"] < LIMIT,
            "permissions-or-size")
    require(hashed(f)==rec["sha256"]==expected, "unexpected-content")
    with f.open("rb") as file:
        require(file.read(32).startswith(b"age-encryption.org/v1\n"), "not-encrypted")
        file.seek(0)
        seen = check_space(api, st.st_size)
        check = api.list_objects_v2(Bucket=BUCKET, Prefix=key, MaxKeys=1)
        require(check.get("KeyCount") == 0 and not check.get("Contents")
                and check.get("IsTruncated") is False, "occupied")
        api.put_object(Bucket=BUCKET, Key=key, Body=file, ContentLength=st.st_size,
                       ContentType="application/octet-stream", StorageClass="STANDARD",
                       Metadata={"sha256":expected})
    return {"prior_bytes":seen, "uploaded":st.st_size, "key":key}


def fetch(api, run, digest, size, dst):
    require(1600 < size < LIMIT, "size")
    obj=api.get_object(Bucket=BUCKET, Key=object_name(run))
    got=hashlib.sha256()
    n=0
    with closing(obj["Body"]) as stream:
        require(obj.get("ContentLength")==size and obj["Metadata"].get("sha256")==digest,
                "metadata")
        require(obj.get("StorageClass","STANDARD")=="STANDARD","storage-class")
        while part:=stream.read(1024*512):
            n+=len(part)
            require(n <= size,"overflow")
            got.update(part)
            dst.write(part)
    require(n == size and got.hexdigest()==digest, "damaged")
    dst.flush()


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("command",choices=["publish","read"])
    p.add_argument("run")
    p.add_argument("digest")
    p.add_argument("size",type=int)
    a=p.parse_args()
    require(re.fullmatch("[a-f0-9]{64}",a.digest), "digest")
    api=client(ACCESS)
    if a.command=="publish":
        print(json.dumps(publish(api,a.run,a.digest)))
    else:
        fetch(api,a.run,a.digest,a.size,sys.stdout.buffer)


if __name__=="__main__":
    try:
        main()
    except Exception as exc:
        code = getattr(exc,"response",{}).get("Error",{}).get("Code","")
        if code not in ("AccessDenied","InvalidAccessKeyId","QuotaExceeded","SlowDown",
                        "ServiceUnavailable","NoSuchKey","NoSuchBucket","SignatureDoesNotMatch"):
            code = ""
        print("Cloud operation stopped", type(exc).__name__,code, file=sys.stderr)
        raise SystemExit(1)
