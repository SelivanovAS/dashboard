"""Снимки СберСуда для восстановления вне VPS. На диск VPS пишется только шифротекст."""
import argparse
import datetime
import gzip
import hashlib
import io
import json
import os
from pathlib import Path, PurePosixPath
import re
import shutil
import stat
import subprocess
import sys
import tarfile
import uuid

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
from snapshot_sources import REGIONS, checked_files, api_snapshot, capture_window

ROOT = Path("/srv/projects/sbersud")
REPOS = ROOT / "court-monitor"
OUT = Path("/var/backups/sbersud-offsite")
KEY = Path("/etc/sbersud-offsite/recipient.txt")
LIMIT = 600_000_000
SCHEMA = "sbersud-snapshot-1"


def utc():
    return datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds")


def require(ok, msg):
    if not ok:
        raise ValueError(msg)


def safe(name):
    p = PurePosixPath(name)
    require(bool(p.parts) and not p.is_absolute() and p.as_posix() == name and
            ".." not in p.parts and "\\" not in name and
            all(ord(x) >= 32 for x in name), "path")
    return name


def mark(s):
    return (s.st_dev, s.st_ino, s.st_size, s.st_mtime_ns, s.st_ctime_ns)


def hashed(path):
    with open(path, "rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


SENSITIVE = re.compile(rb"-----BEGIN (?:OPENSSH |EC |RSA |ENCRYPTED )?PRIVATE KEY-----|"
                       rb"(?:gh[pousr]_[a-zA-Z0-9]{32,}|github_pat_[A-Za-z0-9_]{60,})|"
                       rb"\b[0-9]{8,12}:[a-zA-Z0-9_-]{34,40}\b|AGE-SECRET-KEY-(?:PQ-)?1[A-Z0-9]{42,}")


def scrub(value):
    if isinstance(value, list):
        return [scrub(x) for x in value]
    if not isinstance(value, dict):
        return value
    cleaned = {}
    for key, item in value.items():
        if key.lower() in ("auth", "p256dh", "feed_token", "feed_token_created_at", "password",
                           "token", "secret", "private_key", "api_key", "access_token"):
            continue
        if key.lower() == "endpoint" and isinstance(item, str) and item:
            item = "removed-" + hashlib.sha256(item.encode()).hexdigest()
        cleaned[key] = scrub(item)
    return cleaned


def sanitize_db(db, region):
    """Только временная SQLite в памяти. Не сохраняем ссылки, подписки и коды доступа."""
    names = db.execute("PRAGMA database_list").fetchall()
    require(names in ([(0,"main","")], [(0,"main",""),(1,"temp","")])
            and db.execute("PRAGMA temp_store").fetchone() == (2,), "memory-only")
    require(db.execute("select region from identity").fetchall() == [(region,)], "db-region")
    db.execute("PRAGMA secure_delete=ON")
    excluded, changed, forbidden = {}, 0, []
    keep = {"visit","profile","profile-activity","profile-removed","profile-maintenance",
            "import","progress","admin"}
    for (k,) in db.execute("SELECT key FROM kv").fetchall():
        prefix = k.partition(":")[0]
        if prefix in ("paircode", "calfeed", "sub"):
            excluded[prefix] = excluded.get(prefix,0) + 1
            forbidden.append(k.encode())
            db.execute("DELETE FROM kv WHERE key=?", (k,))
            continue
        require(prefix in keep, "unclassified-record")
        if prefix in ("profile","admin","profile-removed"):
            v = db.execute("SELECT value FROM kv WHERE key=?", (k,)).fetchone()[0]
            raw = json.loads(v)
            adjusted = scrub(raw)
            if raw != adjusted:
                changed += 1
                db.execute("UPDATE kv SET value=? WHERE key=?",
                           (json.dumps(adjusted, ensure_ascii=False, separators=(",",":")).encode(), k))
    db.commit()
    db.execute("VACUUM")
    blob = db.serialize()
    require(not any(v in blob for v in forbidden if len(v)>8), "residual-credential")
    require(not re.search(rb'(?i)"(feed_token|auth|p256dh|password|secret|api_key|private_key|access_token)"\s*:\s*"[^"]+"',blob)
            and b"web.push.apple.com/" not in blob and b"fcm.googleapis.com/" not in blob,
            "residual-private-value")
    counts = {t: db.execute("select count(*) from " + t).fetchone()[0]
              for t in ["kv", "jobs", "requests", "identity"]}
    return {"excluded":excluded, "edited":changed, "counts":counts}


EXTRA_SECRETS = re.compile(
    rb'(?<![A-Za-z0-9])sk-(?:or-v1-|proj-)?[A-Za-z0-9_-]{40,}|'
    rb'(?:web\.push\.apple\.com|fcm\.googleapis\.com)/[a-zA-Z0-9_:/.-]{28,}|'
    rb'(?i:"(?:p256dh|feed_token|private_key|secret_access_key|bot_token|access_token|'
    rb'password|api_key|api_secret)"\s{0,8}:\s{0,8}"[A-Za-z0-9_./+=:-]{16,}")')


def check_material(data):
    require(not SENSITIVE.search(data), "credential-detected")
    lower = data.lower()
    if any(part in lower for part in (b"sk-", b"web.push.apple.com", b"fcm.googleapis.com",
                                      b"p256dh", b"token", b"key", b"password", b"api_secret")):
        require(not EXTRA_SECRETS.search(data), "private-material")


class Reader:
    def __init__(self, fp):
        self.fp = fp
        self.hash = hashlib.sha256()
        self.tail = b""

    def read(self, n):
        v = self.fp.read(n)
        if v:
            data = self.tail + v
            check_material(data)
            self.tail = data[-256:]
        self.hash.update(v)
        return v


def walk(folder):
    require(folder.is_dir() and not folder.is_symlink(), "missing-root")
    def fail(e):
        raise e
    for parent, folders, files in os.walk(folder, onerror=fail):
        folders.sort()
        for f in folders:
            require(not (Path(parent) / f).is_symlink(), "linked-directory")
        for f in sorted(files):
            p = Path(parent) / f
            require(stat.S_ISREG(p.lstat().st_mode), "special-file")
            yield p


class Snapshot:
    def __init__(self, tar, group, run):
        self.tar = tar
        self.meta = dict(schema=SCHEMA, group=group, run=run, started=utc(), regions={},
                         files={}, targets={})
        self.files = self.meta["files"]

    def put(self, name, source, size, mode=0o600, stamp=0):
        safe(name)
        require(name not in self.files and 0 <= size < 500_000_000, "duplicate-or-too-large")
        entry = tarfile.TarInfo(name)
        entry.size, entry.mode, entry.mtime = size, mode & 0o777, stamp
        r = Reader(source)
        self.tar.addfile(entry, r)
        self.files[name] = [size, r.hash.hexdigest(), entry.mode, stamp]

    def file(self, path, name):
        require(path.name.lower() not in {".env", "credentials", "id_rsa", "id_ed25519",
                "s3.json", ".netrc", ".git-credentials"} and not path.name.lower().endswith(
                (".key", ".agekey", ".p12", ".pfx")) and ".git" not in Path(name).parts,
                "excluded-file")
        with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb") as src:
            st = os.fstat(src.fileno())
            require(stat.S_ISREG(st.st_mode), "file-type")
            if path.name == "last_personal_pushes.json":
                clean = json.dumps(scrub(json.load(src)), ensure_ascii=False).encode()
                self.put(name, io.BytesIO(clean), len(clean), st.st_mode, int(st.st_mtime))
            else:
                self.put(name, src, st.st_size, st.st_mode, int(st.st_mtime))
            require(mark(st) == mark(os.fstat(src.fileno())) == mark(path.lstat()), "file-changed")

    def tree(self, folder, name):
        for p in walk(folder):
            self.file(p, name + "/" + p.relative_to(folder).as_posix())

    def current(self, base, name):
        path = (base / "current").resolve(strict=True)
        require(path.is_relative_to(base.resolve()) and path != base.resolve(), "unexpected-current")
        self.meta["targets"][name] = path.relative_to(base.resolve()).as_posix()
        self.tree(path, name + "/current")
        require((base / "current").resolve(strict=True) == path, "release-changed")

    def region(self, region):
        repo = REPOS / REGIONS[region]
        base = "regions/" + region
        run = repo / "ops/mac-local-run"
        api = ROOT / "api" / region
        def git(*args):
            return subprocess.check_output(["/usr/bin/git", "--no-optional-locks",
                "-c", "safe.directory=" + str(repo), "-c", "core.fsmonitor=false",
                "-C", str(repo), *args], stderr=subprocess.DEVNULL)
        with capture_window(REPOS, region) as inventory:
            require((repo / "REGION").read_text().strip() == region, "region")
            require(not any((run / ".runtime" / f).exists() for f in
                    ("parse_txn.json","delivery_txn.json")), "in-progress")
            commit = git("rev-parse","HEAD").strip().decode()
            files = {os.fsdecode(p) for p in git("ls-files","-z").split(b"\0")
                     if p and not p.startswith((b"data/",b"ops/mac-local-run/.runtime/"))}
            files.update(("REGION", ".program-release.json"))
            require({"app.js","scripts/update_cases.py","scripts/court_monitor/storage.py",
                     "ops/mac-local-run/parse_and_push.sh"} <= files, "code-incomplete")
            for name in sorted(files):
                self.file(repo / safe(name), base + "/app/" + name)
            for name in sorted(inventory):
                self.file(repo / "data" / name, base + "/app/data/" + name)
            self.tree(run / ".runtime", base + "/app/ops/mac-local-run/.runtime")
            self.current(api, base + "/api")
            self.file(api / "state/api-index.json", base + "/api/state/api-index.json")
            stats = {}
            db = api_snapshot(api / "state/state.sqlite", transform=lambda tmp:
                              stats.update(sanitize_db(tmp, region)))
            when = utc()
            self.put(base + "/api/state/state.sqlite", io.BytesIO(db), len(db))
            del db
            self.current(ROOT / "sites" / region, base + "/site")
            require(git("rev-parse","HEAD").strip().decode() == commit, "commit-changed")
            self.meta["regions"][region] = dict(head=commit, sqlite_at=when, database=stats,
                data_files=len(inventory), data_bytes=sum(s[2] for s in inventory.values()))
        return inventory

    def data(self):
        initial = {r: checked_files(REPOS, r) for r in REGIONS}
        for r in REGIONS:
            require(self.region(r) == initial[r], "region-changed")
        for sub in ("private/release-jobs", "public-site"):
            self.tree(ROOT / sub, "common/" + sub)
        self.current(ROOT / "admin-ui", "common/admin-ui")
        for n in ("site_publish.py","local_webpush.py","install_site_nginx.py"):
            self.file(ROOT / "site-tools" / n, "common/site-tools/" + n)
        for n in ("requirements.installed.txt","requirements.txt","SOURCE.txt"):
            self.file(Path("/opt/court-monitor-runtime") / n, "common/runtime/" + n)
        for region in ("hmao","tyumen","bashkortostan","ural"):
            sub = "court-monitor-upload-" + region
            self.tree(Path("/opt") / sub, "common/" + sub)
        for r in REGIONS:
            require(checked_files(REPOS, r) == initial[r], "source-changed")
            require(not os.path.lexists(REPOS / REGIONS[r] / "ops/mac-local-run/.run.lock"),
                    "region-busy")

    def finish(self):
        self.meta["completed"] = utc()
        blob = json.dumps(self.meta, sort_keys=True, separators=(",",":")).encode()
        self.put("SNAPSHOT.json", io.BytesIO(blob), len(blob))
        return hashlib.sha256(blob).hexdigest()


def build(folder, group, recipient_hash, binary_hash):
    require(hashed(KEY) == recipient_hash and hashed(HERE / "age") == binary_hash,
            "recipient-or-tool")
    require(shutil.disk_usage(folder).free > 4_000_000_000, "disk-reserve")
    target = folder / (group + ".tar.gz.age")
    with target.open("xb") as out, subprocess.Popen([str(HERE / "age"),"-R",str(KEY)],
            stdin=subprocess.PIPE, stdout=out, stderr=subprocess.DEVNULL) as p:
        with p.stdin, gzip.GzipFile(filename="", fileobj=p.stdin, mode="wb",
                compresslevel=3, mtime=0) as gz, tarfile.open(fileobj=gz,mode="w|",
                bufsize=256*1024) as tar:
            archive = Snapshot(tar, group, folder.name)
            require(group == "data", "group")
            archive.data()
            digest = archive.finish()
        require(p.wait(timeout=25)==0, "age-failure")
        os.fsync(out.fileno())
    require(1600 < target.stat().st_size < LIMIT, "archive-size")
    return dict(bytes=target.stat().st_size, sha256=hashed(target), manifest=digest,
                files=len(archive.files)-1, regions=archive.meta["regions"])


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--public-sha",required=True)
    parser.add_argument("--age-sha",required=True)
    args = parser.parse_args()
    os.umask(0o077)
    require(OUT.resolve()==OUT and OUT.stat().st_mode & 0o077 == 0, "private-spool")
    import fcntl
    with open(REPOS / ".program-install.lock","rb") as lock:
        fcntl.flock(lock, fcntl.LOCK_SH | fcntl.LOCK_NB)
        fcntl.flock(lock, fcntl.LOCK_UN)
    folder = OUT / (datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%dT%H%M%SZ-") +
                    uuid.uuid4().hex)
    folder.mkdir(mode=0o700)
    results = {}
    results["data"] = build(folder, "data", args.public_sha, args.age_sha)
    record = dict(run=folder.name, objects=results, recipient=args.public_sha)
    with (folder / "ready.json").open("x") as fp:
        json.dump(record,fp)
        fp.flush()
        os.fsync(fp.fileno())
    print(json.dumps(record))


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print("SNAPSHOT_FAILED", type(exc).__name__,
              str(exc) if type(exc) in (ValueError, RuntimeError) and len(str(exc)) < 70 else "",
              "line", __import__("traceback").extract_tb(exc.__traceback__)[-1].lineno)
        sys.exit(1)
