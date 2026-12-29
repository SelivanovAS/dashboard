"""Искусственные картотеки, общая программа четырёх территорий. Никакой сети."""
import datetime
from hashlib import sha256
from pathlib import Path
import shutil
import subprocess
import sys
from unittest.mock import patch

import pytest


ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts"))
import prepare_regional_install as install
import program_release as release
import regional_store as store
import site_publish as site


def write(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(release.canonical(value))


def package(folder, region, version):
    code = folder / "files"
    code.mkdir(parents=True)
    (code / "REGION").write_text(region)
    for name in site.STATIC:
        (code / name).write_text(version)
    shutil.copytree(ROOT / "scripts/court_monitor/regions", code / "scripts/court_monitor/regions",
                    ignore=shutil.ignore_patterns("__pycache__"))
    for name in ["ops/vps-run/regional_store.py", "ops/mac-local-run/cloud_run_ok.py",
                 "scripts/court_monitor/config.py", "scripts/court_monitor/ghlog.py"]:
        (code / name).parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(ROOT / name, code / name)
    baseline = dict(schema_version=1, region=region, source_commit="0" * 40, files={})
    lock = dict(schema_version=1, kind="program", source_commit=version * 40,
                source_repo="SelivanovAS/dashboard", repository="SelivanovAS/" + site.REGIONS[region],
                region=region, profile_sha256="0" * 64, protected_prefixes=["data/"],
                baseline_sha256=release.digest(release.canonical(baseline)),
                files={p.relative_to(code).as_posix(): dict(mode="100644", sha256=site.file_hash(p))
                       for p in code.rglob("*") if p.is_file()})
    lock["release_id"] = release.release_id(lock)
    write(folder / "package.json", dict(lock, baseline=baseline))
    return lock


def fixture(tmp_path, monkeypatch, region):
    monkeypatch.setenv("REGION", region)
    source = tmp_path / "old" / site.REGIONS[region]
    target = tmp_path / "new" / source.name
    target.parent.mkdir()
    a = package(tmp_path / "a", region, "a")
    b = package(tmp_path / "b", region, "b")
    shutil.copytree(tmp_path / "a/files", source)
    write(source / release.LOCK, a)
    write(source / store.RUNTIME / "journal.json", dict(entry="kept"))
    data = source / "data"
    for name in ("cases", "cases_bank", "cases_bank_archive", "cases_archive"):
        write(data / (name + ".json"), {"region": {"code": region}, "cases": [{"events": [1]}]})
    write(data / "cases_bank_events.json", {})
    write(data / "last_digest.json", {"issues": []})
    write(data / store.CONTEXT, {"issue_key": "i", "saved_at": datetime.date.today().isoformat()})
    write(data / ".act_summaries.pending.json", {"private": True})
    result = install.prepare(source, tmp_path / "b", target, b["release_id"])
    assert not result["activated"]
    assert not (source / site.STORAGE).exists()
    return source, target, a


@pytest.mark.parametrize("region", site.REGIONS)
def test_separate_program_and_state(tmp_path, monkeypatch, region):
    source, target, a = fixture(tmp_path, monkeypatch, region)
    git = ["git", "-C", str(target)]
    files = subprocess.check_output(git + ["ls-files"], text=True).splitlines()
    assert not any(n.startswith("data/") or ".runtime/" in n for n in files)
    assert site.STORAGE in files and release.LOCK in files
    assert not subprocess.check_output(git + ["remote"])
    root = tmp_path / "sites"
    with patch.object(site, "git", side_effect=AssertionError):
        rev = site.publish(target, region, root, writer=True)
        current = root / region / "current"
        assert current.resolve().name == rev
        assert not (current / "data/.act_summaries.pending.json").exists()
        assert (current / "data/start/cases.json").exists() == (region == "hmao")
        new = dict(region=dict(code=region), cases=[{"id": "new"}])
        write(target / "data/cases.json", new)
        assert site.publish(target, region, root) == rev
        assert site.publish(target, region, root, writer=True) != rev
        assert store.release.load(current / "data/cases.json") == new
    back = tmp_path / "back" / source.name
    back.parent.mkdir()
    install.prepare(target, tmp_path / "a", back, a["release_id"])
    assert (back / "app.js").read_text() == "a"
    assert store.release.load(back / "data/cases.json") == new
    assert (back / store.RUNTIME / "journal.json").read_bytes() == (source / store.RUNTIME / "journal.json").read_bytes()
    assert store.release.load(source / "data/cases.json") != new
    (current / "internal.json").write_text("{}")
    with pytest.raises(ValueError):
        site.publish(target, region, root, writer=True)


def render(region, scratch, report):
    write(scratch / "data/last_digest.json", dict(issues=[dict(key="i", html="test")]))
    value = dict(issue_key="i", region=region, summaries=[])
    write(report, value)
    return value


@pytest.mark.parametrize("region", site.REGIONS)
def test_recover_after_write_before_receipt(tmp_path, monkeypatch, region):
    _, repo, _ = fixture(tmp_path, monkeypatch, region)
    identity = region + ":i"
    private = tmp_path / "private"
    root = tmp_path / "sites"
    state = private / "release-jobs" / region / sha256(identity.encode()).hexdigest()
    kwargs = dict(private=private, root=root)
    with patch.object(store.release, "render", side_effect=render) as rendered, \
            patch.object(store.release, "git", side_effect=AssertionError):
        with patch.object(site, "publish", side_effect=InterruptedError), pytest.raises(InterruptedError):
            store.deliver(repo, region, identity, **kwargs)
        assert (repo / store.PENDING).exists() and not (state / "job.json").exists()
        store.deliver(repo, region, **kwargs)
        assert not (repo / store.PENDING).exists()
        assert store.release.load(repo / "data" / store.CONTEXT)["delivery_id"] == identity
        with pytest.raises(ValueError):
            store.deliver(repo, region, identity, **kwargs)
        assert rendered.call_count == 1
    job = store.release.load(state / "job.json")
    assert job["push_owner"] == "vps" and job["offline_ready"] and job["delivery_id"] == identity
    # Сайт уже мог обновиться, но база для push относится только к этому выпуску.
    write(repo / "data/cases.json", dict(region=dict(code=region), cases=[]))
    site.publish(repo, region, root, writer=True)
    push = store.release.local_webpush
    calls = []

    def send(args, *, cwd, **options):
        assert "git" not in args
        assert store.release.load(cwd / "data/cases.json")["cases"]
        calls.append(1)
        write(cwd / "private-journal.json", {})
        write(cwd / "report.json", {"push": {"status": "complete"}})

    with patch.object(push, "settings", return_value={}), patch.object(push, "ready"), \
            patch.object(push, "check_publication"), patch.object(push, "publish_saved_journal"), \
            patch.object(push.subprocess, "run", side_effect=send):
        for _ in range(2):
            assert push.deliver(repo, state, job, region) == {"status": "complete"}
    assert calls == [1]
    assert not list((state / "published").iterdir())
    assert (state / "job.json").is_file() and (state / "push-result.json").is_file()


def test_block_wrong_region_busy_and_damaged_program(tmp_path, monkeypatch):
    _, repo, a = fixture(tmp_path, monkeypatch, "tyumen")
    with pytest.raises(ValueError):
        site.publish(repo, "hmao", tmp_path / "sites", writer=True)
    back = tmp_path / "back" / repo.name
    back.parent.mkdir()
    lock = repo / store.RUN / ".run.lock"
    lock.mkdir()
    with pytest.raises(release.ReleaseError):
        install.prepare(repo, tmp_path / "a", back, a["release_id"])
    lock.rmdir()
    (repo / "app.js").write_text("tamper")
    with pytest.raises(release.ReleaseError):
        install.prepare(repo, tmp_path / "a", back, a["release_id"])
    assert not back.exists()
    with pytest.raises(ValueError):
        site.publish(repo, "tyumen", tmp_path / "sites", writer=True)
