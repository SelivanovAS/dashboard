"""Автономное восстановление снимка. Не подключается к рабочим службам, сайтам или базам."""
import argparse
import ast
import contextlib
import gzip
import hashlib
import io
import json
import logging
import os
from pathlib import Path, PurePosixPath
import re
import shutil
import sqlite3
import stat
import subprocess
import sys
import tarfile
import tempfile
import types

TRUSTED = {
    "scripts/court_monitor/storage.py": {
        "load_json": "c054733375d1a5b8057e53b35f879267decba0218088c76908193b0143a0d76b",
        "bank_events_key": "c334d0197c88b4677e4cb704054fec38e672682941d4adc577769c338b5ace64",
        "load_bank_json": "3b2babe601f042e77253da9d349be0cbf9c4d65973be65787224b0db01d606f5"
    },
    "ops/vps-run/local_release.py": {
        "load": "d18bac24523ffca919d1015d81d37ed1b7a9da69a2472d18710cf0f5d9b54f7c",
        "verify_digest": "cf1cd1ce09635dc0ca80c01e706f57da72d6034246960b8483af8c406a3e0802",
        "deliver_parts": "96b59fd52d1c3cb6e5178c1c8e59faec5f97d3cd88902170b1fdbf905d275b8a",
        "drain": "8a3b32cffb87225089bc56abfe24c697b8693eac324b46a9036860991e184305"
    },
    "scripts/court_monitor/webpush_receipts.py": {
        "Receipts": "769c5e5c051569084788467415510912a17968885da744ce0dfdcb856a5c32d4"
    },
    "ops/vps-run/local_webpush.py": {
        "deliver": "5fc66fd033c717d8d1a791c0a4922d0d444822ed5370a122f98bd81e98390c73"
    }
}
REGIONS = ("hmao", "tyumen", "sverdlovsk_yanao", "bashkortostan")


def require(ok, msg):
    if not ok:
        raise ValueError(msg)


def sha(path):
    h = hashlib.sha256()
    with path.open("rb") as f:
        for b in iter(lambda:f.read(524288), b""):
            h.update(b)
    return h.hexdigest()


# Отдельный контроль уже расшифрованных файлов перед загрузкой и при восстановлении.
PRIVATE_MATERIAL = re.compile(
    rb'-----BEGIN (?:[A-Z0-9]+ )*PRIVATE KEY-----|AGE-SECRET-KEY-(?:PQ-)?1[A-Z0-9]{42,}|'
    rb'(?<![A-Za-z0-9])sk-(?:or-v1-|proj-)?[A-Za-z0-9_-]{40,}|gh[pousr]_[a-zA-Z0-9]{32,}|'
    rb'github_pat_[A-Za-z0-9_]{60,}|\b[0-9]{8,12}:[a-zA-Z0-9_-]{34,40}\b|'
    rb'(?:https?://)?(?:web\.push\.apple\.com|fcm\.googleapis\.com)/[a-zA-Z0-9_:/.-]{28,}|'
    rb'(?i:"(?:p256dh|feed_token|private_key|secret_access_key|bot_token|access_token|'
    rb'password|api_key|api_secret)"\s{0,8}:\s{0,8}"[A-Za-z0-9_./+=:-]{16,}")')


def check_payload(path):
    """Контрольные суммы и проверка без вывода содержимого в журнал."""
    name = path.name.lower()
    require(name not in {".env","credentials","id_rsa","id_ed25519","s3.json",".netrc",
                         ".git-credentials"} and not name.endswith((".key",".agekey",".p12",".pfx")),
            "excluded-file")
    h = hashlib.sha256()
    tail = b""
    with path.open("rb") as f:
        for chunk in iter(lambda:f.read(524288), b""):
            view = tail + chunk
            require(not PRIVATE_MATERIAL.search(view), "private-material")
            h.update(chunk)
            tail = view[-256:]
    return h.hexdigest()


def safe(name):
    p = PurePosixPath(name)
    require(bool(p.parts) and not p.is_absolute() and p.as_posix() == name
            and ".." not in p.parts and "\\" not in name and all(ord(x)>=32 for x in name),
            "unsafe-name")
    return name


def extract(stream, dest, rec):
    dest.mkdir(mode=0o700, exist_ok=False)
    total = 0
    inventory = {}
    manifest = None
    with gzip.GzipFile(fileobj=stream,mode="rb") as gz, tarfile.open(fileobj=gz, mode="r|") as tf:
        for m in tf:
            name = safe(m.name)
            total += m.size
            require(manifest is None and m.isreg() and name not in inventory and
                    not m.linkname and not m.issparse() and 0 <= m.size < 500_000_000
                    and total < 2_000_000_000 and len(inventory) < 35000, "invalid-member")
            if name == "SNAPSHOT.json":
                require(m.size < 16000000, "oversize-manifest")
                raw = tf.extractfile(m).read()
                require(hashlib.sha256(raw).hexdigest()==rec["manifest"], "manifest-digest")
                manifest = json.loads(raw)
                continue
            require(name.startswith(("regions/","common/")), "unexpected-scope")
            f = dest / name
            f.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
            with tf.extractfile(m) as s, f.open("xb") as out:
                shutil.copyfileobj(s, out, 256 * 1024)
            f.chmod(0o700 if m.mode & 0o100 else 0o600)
            os.utime(f, (m.mtime, m.mtime))
            inventory[name] = [f.stat().st_size,check_payload(f),m.mode,m.mtime]
        # tarfile прочитал первый пустой заголовок, но в его буфере и в gzip
        # остались второй нулевой блок и выравнивание до границы записи tar.
        size = tarfile.RECORDSIZE
        start = tf.offset + tarfile.BLOCKSIZE
        end = ((start + tarfile.BLOCKSIZE + size - 1) // size) * size
        require(tf.fileobj.tell() == start and
                tf.fileobj.read(size + 1) == bytes(end - start)
                and not gz.read(1), "trailing-data")
    require(manifest and manifest["schema"]=="sbersud-snapshot-1"
            and manifest["group"]=="data" and manifest["files"]==inventory
            and rec["files"]==len(inventory) and rec["regions"]==manifest["regions"]
            and set(manifest["regions"])==set(REGIONS), "inventory-mismatch")
    return manifest


def offline(event, args):
    if event.startswith("socket.") or event in {"os.system","os.posix_spawn","os.exec",
                                              "os.fork","subprocess.Popen","ctypes.dlopen"}:
        raise RuntimeError("offline-only")


def no_send(*args, **kwargs):
    raise RuntimeError("unexpected-send")


def selected_functions(repo):
    # Исполняются только проверенные по контрольным суммам функции. Импорты,
    # запуск приложения, чтение конфигурации доставки и сетевые транспорты исключены.
    env = dict(json=json, os=os, Path=Path, sys=sys, hashlib=hashlib, sqlite3=sqlite3,
               sha256=hashlib.sha256, __name__="offline_rehearsal",
               publish_saved_journal=lambda *args:None, check_publication=no_send,
               log=logging.getLogger("rehearsal"),
               vps_telegram=types.SimpleNamespace(config=lambda path:{"token":"offline","chat_id":"offline"},request=no_send),
               save=no_send, github_report=no_send)
    for rel, expected in TRUSTED.items():
        src = (repo / rel).read_text(encoding="utf-8")
        picked = [n for n in ast.parse(src).body if isinstance(n,(ast.FunctionDef,ast.ClassDef)) and n.name in expected]
        require(len(picked)==len(expected), "missing-routines")
        for n in picked:
            require(not n.decorator_list and
                    hashlib.sha256(ast.get_source_segment(src,n).encode()).hexdigest()==expected[n.name],
                    "routine-changed-" + n.name)
        exec(compile(ast.Module(body=picked,type_ignores=[]),rel,"exec"), env)
    return types.SimpleNamespace(**env)


def read(path):
    return json.loads(path.read_bytes())


def check_index(index, site):
    """Сопоставляем сайт и его индекс. Один номер встречается в разных судах."""
    def identity(record):
        def court_key(instance):
            if instance is None:
                instance = {}
            require(isinstance(instance, dict), "case-instance")
            return (instance.get("court_domain"), str(instance.get("srv_num") or ""),
                    instance.get("case_number"))
        first = court_key(record["first_instance"])
        # Дела, найденные по апелляции, могут ещё не иметь карточки первой
        # инстанции. Указатель сайта представляет такую карточку пустым объектом.
        if not any(first):
            appeal = court_key(record.get("appeal"))
            require(any(appeal), "missing-instance")
            return (record["id"], first, appeal, (record.get("appeal") or {}).get("court"))
        return (record["id"], first)
    counts = {}
    for group, name in (("main", "cases.json"), ("bank", "cases_bank.json")):
        source = site / "data" / name
        require(index["source_hashes"][name] == sha(source), "index-source")
        cases = read(source)["cases"]
        listing = index[group]["cases"]
        require(isinstance(listing, list) and len(listing) == len(cases) and
                all(identity(x) == identity(y) for x,y in zip(cases, listing)), "index-cases")
        counts[group] = len(listing)
    return counts


def verify_region(folder, info, region):
    root = folder / "regions" / region
    repo = root / "app"
    data = repo / "data"
    site = root / "site/current"
    state = root / "api/state"
    index = read(state/"api-index.json")
    require((repo/"REGION").read_text().strip() == region and
            read(repo/".program-release.json")["region"]==region
            and index["region"]==region, "region")
    logic = selected_functions(repo)
    files = [p for p in data.rglob("*") if p.is_file()]
    require(len(files)==info["data_files"] and sum(f.stat().st_size for f in files)==info["data_bytes"],
            "data-totals")
    totals = {"files":len(files),"active":0,"archive":0,"bank":0,"bank_archive":0,"events":0}
    totals["site_index"] = check_index(index, site)
    for f in sorted(data.glob("cases*.json")):
        if f.name.endswith("_events.json"):
            continue
        require(re.fullmatch(r"cases(?:_bank)?(?:_archive(?:_[0-9]+)?)?\.json", f.name),
                "unexpected-cases")
        if "_bank" in f.name:
            events_file = f.with_name(f.stem + "_events.json")
            cases = logic.load_bank_json(str(f),str(events_file))["cases"]
            events = read(events_file)["events"]
            links = {logic.bank_events_key(c):c["first_instance"]["events"] for c in cases}
            require(len(links)==len(cases) and all(k in links and links[k]==v for k,v in events.items())
                    and all(events.get(k,[])==v for k,v in links.items()),"event-links")
            totals["events"]+=sum(len(v) for v in links.values())
            key="bank_archive" if "_archive" in f.name else "bank"
        else:
            cases = logic.load_json(str(f))["cases"]
            key="archive" if "_archive" in f.name else "active"
        require(isinstance(cases,list) and all(isinstance(c,dict) for c in cases),"cases")
        totals[key]+=len(cases)
        del cases
    ctx = read(data/"last_digest_context.json")
    require(ctx["delivery_id"] == region+":"+ctx["issue_key"], "delivery-id")
    digest = logic.verify_digest(repo,ctx["issue_key"])
    publication = read(site/"publication.json")
    require(publication["region"]==region and publication["digest_sha256"]==
            sha(site/"data/last_digest.json")==digest, "published-digest")
    totals["published_head_matches"] = publication["commit"] == info["head"]
    totals["site_files"] = sum(1 for f in site.rglob("*") if f.is_file())
    totals["delivered"]=bool(ctx.get("delivered_at"))
    common = [f for f in site.rglob("*") if f.is_file() and
              f.name != "publication.json" and "start" not in f.relative_to(site).parts]
    different = [f for f in common if not (repo/f.relative_to(site)).is_file() or
                 sha(f)!=sha(repo/f.relative_to(site))]
    totals["different_site_files"]=len(different)
    if totals["published_head_matches"]:
        require(not different, "site-vs-checkout")
    receipts_cls = logic.Receipts
    with tempfile.TemporaryDirectory(prefix="offline-push-") as scratch:
        local = receipts_cls(Path(scratch)/"test.sqlite")
        fake = "https://not-connected.invalid/check"
        require(local.claim(fake) is None, "test-first")
        local.finish(fake,"accepted")
        require(local.claim(fake)=="accepted","test-repeat")
    dbpath = state/"state.sqlite"
    with contextlib.closing(sqlite3.connect(dbpath.resolve().as_uri()+"?mode=ro&immutable=1",uri=True)) as db:
        db.execute("PRAGMA query_only=ON")
        db.execute("PRAGMA trusted_schema=OFF")
        require(db.execute("PRAGMA integrity_check").fetchall()==[("ok",)] and
                db.execute("PRAGMA foreign_key_check").fetchone() is None and
                db.execute("select region from identity").fetchall()==[(region,)],"sqlite")
        counts = {n:db.execute("select count(*) from "+n).fetchone()[0] for n in
                  ["kv","identity","requests","jobs"]}
        require(counts==info["database"]["counts"],"sqlite-counts")
        def number(prefix):
            return db.execute("select count(*) from kv where key like ?",(prefix+":%",)).fetchone()[0]
        require(not any(number(p) for p in ("paircode","calfeed","sub")),"auth-data")
        totals.update(kv=counts["kv"],jobs=counts["jobs"],profiles=number("profile"),imports=number("import"))
    completed, receipts, pending = 0,0,0
    databases, accepted, expired, others, saved = 0,0,0,0,0
    for job in (folder/"common/private/release-jobs"/region).rglob("job.json"):
        if not read(job).get("complete"):
            pending+=1
            continue
        for _ in range(2):
            logic.drain(job.parent, "offline", region)
        completed+=1
        push = job.parent/"push-result.json"
        if push.is_file():
            for _ in range(2):
                require(logic.deliver(repo,job.parent,{},region)==read(push), "push-replay")
            saved+=1
        ledger = job.parent/"web-receipts"
        if ledger.exists():
            with contextlib.closing(sqlite3.connect(ledger.resolve().as_uri()+"?mode=ro&immutable=1",uri=True)) as conn:
                conn.execute("PRAGMA trusted_schema=OFF")
                require(conn.execute("pragma integrity_check").fetchall()==[("ok",)], "web-receipts")
                databases+=1
                for status,n in conn.execute("select status,count(*) from receipts group by status"):
                    if status=="accepted":
                        accepted+=n
                    elif status=="expired":
                        expired+=n
                    else:
                        others+=n
        telegram = job.parent/"telegram.json"
        if telegram.is_file():
            fr=read(telegram)
            require(len(fr["parts"])==len(fr["receipts"]) and
                    all(r.get("ok") for r in fr["receipts"]),"receipt-state")
            require(logic.deliver_parts(job.parent,fr),"receipt-replay")
            receipts+=len(fr["receipts"])
    require(completed>0 and receipts>0, "missing-ledger")
    totals.update(completed=completed,acknowledged_parts=receipts,pending=pending,
                  push_databases=databases,push_accepted=accepted,push_expired=expired,
                  push_other=others,push_reports=saved)
    return totals


def restore(age, key, encrypted, receipt, dest):
    obj = receipt["objects"]["data"]
    require(stat.S_ISREG(key.lstat().st_mode) and key.stat().st_uid==os.geteuid()
            and not key.stat().st_mode&0o077, "key-file")
    require(sha(encrypted)==obj["sha256"] and encrypted.stat().st_size==obj["bytes"],"ciphertext")
    require(not os.path.lexists(dest) and shutil.disk_usage(dest.parent).free>3_000_000_000,"destination")
    with subprocess.Popen([str(age),"-d","-i",str(key),str(encrypted)],
                          stdout=subprocess.PIPE,stderr=subprocess.DEVNULL) as proc:
        with proc.stdout as stream:
            manifest=extract(stream,dest,obj)
            require(not stream.read(1), "trailing-cipher")
        require(proc.wait(timeout=25)==0, "authentication-failed")
    require(manifest["run"]==receipt["run"],"run")
    sys.addaudithook(offline)
    regions={}
    for region in REGIONS:
        regions[region]=verify_region(dest,manifest["regions"][region],region)
    return dict(run=receipt["run"],verified_files=obj["files"],regions=regions)


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    for option in ("age","key","encrypted","receipt"):
        parser.add_argument("--"+option,type=Path,required=True)
    parser.add_argument("--keep-new-directory",type=Path)
    args=parser.parse_args()
    os.umask(0o077)
    with tempfile.TemporaryDirectory(prefix="sbersud-check-") as temp:
        target=args.keep_new_directory or Path(temp)/"restore"
        result=restore(args.age,args.key,args.encrypted,read(args.receipt),target)
        print(json.dumps(result,sort_keys=True))


if __name__=="__main__":
    try:
        main()
    except Exception as exc:
        import traceback
        why = str(exc) if type(exc)==ValueError and re.fullmatch("[a-z_-]{1,50}",str(exc)) else ""
        print("CHECK_FAILED",type(exc).__name__,why,
              [s.lineno for s in traceback.extract_tb(exc.__traceback__)[-5:]],file=sys.stderr)
        sys.exit(1)
