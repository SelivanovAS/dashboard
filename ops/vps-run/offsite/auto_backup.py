"""Отдельные задания systemd. Создание без сети, отправка без доступа к проекту."""
import argparse
import datetime as dt
import fcntl
import json
import os
from pathlib import Path
import re
import shutil
import stat
import subprocess
import sys
import tempfile
import uuid
from zoneinfo import ZoneInfo

sys.path.insert(0, str(Path(__file__).resolve().parent))
import make_snapshot as pack
from cloud_archive import ACCESS, BUCKET, client
from make_snapshot import require

ROOT = pack.OUT / "automatic"
LOCAL = ZoneInfo("Asia/Yekaterinburg")
PATTERN = r"[0-9]{8}T[0-9]{6}Z-[0-9a-f]{32}"
TIERS = {"daily": 14, "weekly": 8, "monthly": 12}
MAX_TOTAL = 8_000_000_000
WARN = 7_000_000_000
FILE = "data.tar.gz.age"
PRE = "auto/v1/"
PROTECTED = "snapshots/v1/<BASELINE_RUN>/" + FILE
FIRST_HASH = "<BASELINE_SHA256>"
POLICY = Path("/etc/sbersud-offsite/automatic.json")


def now():
    return dt.datetime.now(LOCAL)


def date_of(run):
    require(re.fullmatch(PATTERN, run), "run")
    stamp = dt.datetime.strptime(run[:16], "%Y%m%dT%H%M%SZ")
    return stamp.replace(tzinfo=dt.timezone.utc).astimezone(LOCAL).date()


def private_file(path):
    s = path.lstat()
    require(stat.S_ISREG(s.st_mode) and s.st_nlink == 1 and
            s.st_uid == os.geteuid() and not s.st_mode & 0o077, "permissions")
    return s.st_size


def read(path):
    require(private_file(path) < 200000, "state-size")
    return json.loads(path.read_bytes())


def write(path, data):
    temp = path.with_name("." + path.name + "." + uuid.uuid4().hex)
    with os.fdopen(os.open(temp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w") as f:
        json.dump(data, f, sort_keys=True)
        f.flush()
        os.fsync(f.fileno())
    temp.replace(path)
    fd = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def folders():
    return sorted(p for p in ROOT.iterdir() if re.fullmatch(PATTERN, p.name)
                  and p.is_dir() and not p.is_symlink())


def pending():
    return [p for p in folders() if not (p / "verified.json").exists()]


def quiet():
    workers = ["court-" + name + ".service" for name in
               ("history","retry","parse","import","import-poll","delivery")]
    state = subprocess.check_output(["/usr/bin/systemctl", "show", "--property=ActiveState",
                                     "--value", *workers],timeout=10).decode().split()
    require(len(state) == len(workers) and all(s in ("inactive","failed") for s in state),
            "workers-busy")
    require(not any(os.path.lexists(pack.REPOS / repo / "ops/mac-local-run/.run.lock")
                    for repo in pack.REGIONS.values()), "workers-busy")
    with open(pack.REPOS / ".program-install.lock","rb") as lock:
        fcntl.flock(lock, fcntl.LOCK_SH | fcntl.LOCK_NB)
    mem = re.search(r"MemAvailable:\s+(\d+)",Path("/proc/meminfo").read_text())
    require(mem and int(mem[1]) >= 600000, "low-memory")


def capture(policy):
    today = now().date()
    if any(date_of(f.name) == today for f in folders()):
        print("Reusing existing job")
        return
    require(shutil.disk_usage(ROOT).free >= 5_000_000_000, "low-disk")
    require(sum(p.stat().st_size for p in ROOT.rglob("*") if p.is_file()) <
            2_000_000_000, "spool-full")
    quiet()
    stamp = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ-")
    run = stamp + uuid.uuid4().hex
    with tempfile.TemporaryDirectory(dir=ROOT, prefix=".new-") as scratch:
        folder = Path(scratch) / run
        folder.mkdir(mode=0o700)
        result = pack.build(folder, "data", policy["recipient"], policy["age"])
        require(20_000_000 < result["bytes"] < pack.LIMIT and
                result["files"] > 1600 and set(result["regions"]) == set(pack.REGIONS),
                "incomplete")
        quiet()
        write(folder / "ready.json", {"run":run, "objects":{"data":result},
                                      "recipient":policy["recipient"]})
        folder.rename(ROOT / run)
    print("Encrypted", run, result["files"], result["bytes"])


def object_key(tier, index):
    require(tier in TIERS and 0 <= index < TIERS[tier], "scope")
    return PRE + tier + "/" + ("%02d" % (index + 1)) + ".tar.gz.age"


def period(tier, day):
    if tier == "weekly":
        return day - dt.timedelta(days=day.weekday())
    if tier == "monthly":
        return day.replace(day=1)
    return day


def plan(ledger, day, policy):
    # Если начало недели/месяца пропущено, берём первый успешный снимок периода.
    start = dt.date.fromisoformat(policy["start"])
    require(day >= start, "calendar")
    for tier,count in TIERS.items():
        mark = period(tier, day)
        if mark < start:
            continue
        keys = [object_key(tier,i) for i in range(count)]
        used = [k for k in keys if k in ledger]
        newest = max(used, key=lambda k:ledger[k]["run"], default=None)
        if newest:
            last = date_of(ledger[newest]["run"])
            require(last <= day, "clock")
            if period(tier,last) == mark:
                continue
        if len(used) < count:
            key = next(k for k in keys if k not in used)
        else:
            require(policy["rotate"] is True, "rotation-disabled")
            key = min(used, key=lambda k:ledger[k]["run"])
            require(key != newest and date_of(ledger[key]["run"]) < mark, "recent")
        yield key, newest


def inventory(api):
    page = api.list_object_versions(Bucket=BUCKET, MaxKeys=100)
    parts = api.list_multipart_uploads(Bucket=BUCKET, MaxUploads=1)
    require(page.get("IsTruncated") is False and parts.get("IsTruncated") is False
            and not parts.get("Uploads") and not page.get("DeleteMarkers"), "inventory")
    found = {}
    for v in page.get("Versions", []):
        key = v["Key"]
        require(v["IsLatest"] is True and v["VersionId"] == "null"
                and key not in found and v["StorageClass"] == "STANDARD"
                and type(v["Size"]) == int and v["Size"] > 0, "storage-change")
        found[key] = v["Size"]
    require(found.get(PROTECTED) == 154634788, "baseline-missing")
    return found


def check_header(obj, expected):
    require(obj["ContentLength"] == expected["bytes"] and
            obj["Metadata"].get("sha256") == expected["sha256"] and
            obj.get("StorageClass","STANDARD") == "STANDARD", "metadata")
    if "run" in expected:
        require(obj["Metadata"].get("run") == expected["run"] and
                obj["Metadata"].get("manifest") == expected["manifest"], "ownership")


def head(api, key, expected):
    check_header(api.head_object(Bucket=BUCKET, Key=key), expected)


def verify(api, key, expected):
    from contextlib import closing
    import hashlib
    obj = api.get_object(Bucket=BUCKET, Key=key)
    total, h = 0, hashlib.sha256()
    with closing(obj["Body"]) as stream:
        check_header(obj, expected)
        while chunk := stream.read(524288):
            total += len(chunk)
            require(total <= expected["bytes"], "oversize")
            h.update(chunk)
    require(total == expected["bytes"] and h.hexdigest() == expected["sha256"], "readback")


def budget(found, add, limit):
    require(type(limit) == int and 0 < limit <= MAX_TOTAL and 0 <= add < pack.LIMIT
            and sum(found.values()) + add <= limit, "quota")


def upload_one(api, key, previous, ledger, data, path, limit):
    # Разрыв связи после PUT: если нужные байты уже там, только перепроверяем их.
    known = set(ledger)
    found = inventory(api)
    require({k for k in found if k.startswith(PRE)} - known <= {key}, "unknown-backup")
    if key in found:
        obj = api.head_object(Bucket=BUCKET, Key=key)
        if obj["Metadata"].get("run") == data["run"]:
            verify(api, key, data)
            return
        require(key in ledger and previous and key != previous, "conflict")
        check_header(obj, ledger[key])
        verify(api, previous, ledger[previous])
    else:
        require(key not in ledger, "missing-backup")
    found = inventory(api)
    budget(found, data["bytes"], limit)
    if key in ledger:
        require(key in found, "conflict")
        head(api, key, ledger[key])
    else:
        require(key not in found, "conflict")
    with path.open("rb") as src:
        require(src.read(32).startswith(b"age-encryption.org/v1\n"), "plaintext")
        src.seek(0)
        api.put_object(Bucket=BUCKET,Key=key,Body=src,ContentLength=data["bytes"],
                       ContentType="application/octet-stream", StorageClass="STANDARD",
                       Metadata={k:str(data[k]) for k in ("run","sha256","manifest","files")})
    verify(api, key, data)


def transfer(api, folder, policy):
    rec = read(folder / "ready.json")
    run = rec["run"]
    require(run == folder.name and rec["recipient"] == policy["recipient"]
            and set(rec["objects"]) == {"data"}, "receipt")
    day = date_of(run)
    obj = rec["objects"]["data"]
    path = folder / FILE
    require(20_000_000 < private_file(path) == obj["bytes"] < pack.LIMIT and
            obj["files"] > 1600 and set(obj["regions"]) == set(pack.REGIONS)
            and pack.hashed(path) == obj["sha256"], "local-file")
    summary = {k:obj[k] for k in ("sha256","bytes","manifest","files")}
    summary["run"] = run
    state = ROOT / "slots.json"
    ledger = read(state) if state.exists() else {}
    limit = policy["limit"]
    require(policy["cloud"] is True, "not-enabled")
    head(api, PROTECTED, {"sha256":FIRST_HASH,"bytes":154634788})
    keys = list(plan(ledger, day, policy))
    current = inventory(api)
    # До первой отправки резервируем место на всю серию, даже при замене файлов.
    if keys:
        fresh = 0
        for k, _ in keys:
            if k in current:
                meta = api.head_object(Bucket=BUCKET,Key=k)
                if meta["Metadata"].get("run") == run:
                    continue
            fresh += 1
        require(sum(current.values()) + obj["bytes"] * fresh <= limit, "quota")
    budget(current, 0, limit)
    require(set(ledger) <= current.keys(), "missing-backup")
    require(set(ledger) <= {object_key(t,i) for t,c in TIERS.items() for i in range(c)},
            "state-scope")
    require({k for k in current if k.startswith(PRE)} <= set(ledger) | {k for k,_ in keys},
            "unknown-backup")
    changed = {key for key,_ in keys}
    for k,entry in ledger.items():
        if k not in changed:
            head(api,k,entry)
    for key,previous in keys:
        upload_one(api, key, previous, ledger, summary, path, limit)
        ledger[key] = summary
        write(state, ledger)
        print("Verified", key, run, obj["bytes"])
    slots = [k for k,d in ledger.items() if d == summary]
    require(any(k.startswith(PRE + "daily/") for k in slots), "missing-daily")
    for k in slots:
        if k not in changed:
            verify(api,k,summary)
    found = inventory(api)
    budget(found,0,limit)
    require(all(found.get(k) == d["bytes"] for k,d in ledger.items()), "bad-size")
    used = sum(found.values())
    report = dict(summary, slots=slots, verified=now().isoformat(timespec="seconds"),
                  occupied=used, limit=limit,
                  warning=(used >= min(WARN, limit*0.87) or
                           obj["bytes"] * (sum(TIERS.values())+1) + 154635044 > limit))
    write(folder / "verified.json", report)
    print("Confirmed", run, "occupied",used,"limit",limit)


def trim():
    # Никогда не затрагивает первые ручные копии, непроверенные файлы или чужие пути.
    confirmed = [p for p in folders() if (p / "verified.json").exists()]
    for p in confirmed[:-2]:
        if not (p/FILE).exists():
            continue
        receipt = read(p / "verified.json")
        require(receipt["run"] == p.name and private_file(p/FILE) == receipt["bytes"]
                and pack.hashed(p/FILE) == receipt["sha256"], "local-history")
        (p/FILE).unlink()


def run():
    parser = argparse.ArgumentParser()
    parser.add_argument("operation",choices=["capture","transfer"])
    op = parser.parse_args().operation
    os.umask(0o077)
    require(ROOT.resolve() == ROOT and ROOT.stat().st_uid == os.geteuid()
            and not ROOT.stat().st_mode & 0o077, "spool")
    with (ROOT / ".lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        policy = read(POLICY)
        if op == "capture":
            capture(policy)
        elif not policy["cloud"]:
            print("Local only, automatic upload disabled")
        elif pending():
            transfer(client(ACCESS), pending()[0], policy)
            trim()
        else:
            print("No pending uploads")


if __name__ == "__main__":
    try:
        run()
    except Exception as exc:
        reason = str(exc) if isinstance(exc,ValueError) and re.fullmatch(
            "[a-z-]{1,48}",str(exc)) else type(exc).__name__
        print("Backup stopped",reason,flush=True)
        sys.exit(1)
