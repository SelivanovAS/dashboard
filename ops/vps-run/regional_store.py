"""Хранение региональных данных на VPS. Запись только под блокировкой исполнителя."""
from hashlib import sha256
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import time

import local_release as release
import site_publish as site


CONTEXT = "last_digest_context.json"
RUN = Path("ops/mac-local-run")
RUNTIME = RUN / ".runtime"
PENDING = RUNTIME / "regional-release"


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def sync(path):
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def replace_file(source, target, expected):
    require(site.file_hash(source) == expected, "Повреждён снимок выпуска")
    with tempfile.TemporaryDirectory(dir=target.parent) as tmp:
        staged = Path(tmp) / "file"
        shutil.copyfile(source, staged)
        require(site.file_hash(staged) == expected, "Ошибка записи выпуска")
        sync(staged)
        os.replace(staged, target)
        sync(target.parent)


def data_hashes(folder):
    result = {}
    for path in folder.iterdir():
        if path.is_symlink():
            raise ValueError("Ссылка в картотеке")
        if path.is_file() and (release.output_path(path) or path.name == CONTEXT):
            result[path.name] = site.file_hash(path)
    return result


def prepare(repo, region, delivery_id):
    """Собрать без рассылки и записать журнал до первой замены в data."""
    context = release.load(repo / "data" / CONTEXT)
    require(delivery_id == region + ":" + context["issue_key"]
            and context.get("delivery_id") in (None, "", delivery_id)
            and not context.get("delivered_at"), "Выпуск уже закрыт или изменился")
    runtime = repo / RUNTIME
    runtime.mkdir(mode=0o700, exist_ok=True)
    before = data_hashes(repo / "data")
    with tempfile.TemporaryDirectory(dir=runtime) as tmp:
        scratch = Path(tmp) / "build"
        scratch.mkdir(mode=0o700)
        shutil.copytree(repo / "scripts", scratch / "scripts")
        shutil.copytree(repo / "data", scratch / "data")
        shutil.copyfile(repo / "REGION", scratch / "REGION")
        stage = Path(tmp) / "new"
        stage.mkdir(mode=0o700)
        report = release.render(region, scratch, stage / "render.json")
        require(report["region"] == region and report["issue_key"] == context["issue_key"]
                and release.load(stage / "render.json") == report, "Чужой отчёт")
        digest = release.verify_digest(scratch, context["issue_key"])
        require(site.file_hash(scratch / "data" / CONTEXT) == before[CONTEXT],
                "Сборка подменила контекст")
        mark = subprocess.check_output([sys.executable, "-B", str(repo / RUN / "cloud_run_ok.py"),
                                        "--mark-delivered"], cwd=scratch, text=True)
        require(mark.strip() == delivery_id, "Не удалось закрепить выпуск")
        after = data_hashes(scratch / "data")
        require(before.keys() <= after.keys() and before == data_hashes(repo / "data"),
                "Неполный или изменившийся снимок")
        for name, checksum in after.items():
            if before.get(name) != checksum:
                replace_file(scratch / "data" / name, stage / name, checksum)
        sync(stage / "render.json")
        release.save(stage / "plan.json", dict(delivery_id=delivery_id, digest_hash=digest,
                     created=time.time(), before=before, after=after,
                     report_hash=site.file_hash(stage / "render.json")))
        stage.rename(repo / PENDING)
        sync(runtime)


def commit(repo, region, state, identity, *, root=site.ROOT):
    """Продолжить прерванную запись. Тот же ID никогда не получает новую очередь."""
    stage = repo / PENDING
    plan = release.load(stage / "plan.json")
    before, after = plan["before"], plan["after"]
    require(plan["delivery_id"] == identity and identity.startswith(region + ":")
            and before.keys() <= after.keys() and CONTEXT in before
            and state.name == sha256(identity.encode()).hexdigest()
            and site.file_hash(stage / "render.json") == plan["report_hash"],
            "Неизвестная транзакция")
    for name in after:
        require(Path(name).name == name and (name == CONTEXT or release.output_path(Path(name))),
                "Посторонний путь в журнале")
    present = data_hashes(repo / "data")
    require(before.keys() <= present.keys() <= after.keys() and
            all(present.get(n) in (before.get(n), after[n]) for n in after),
            "Данные изменены другим процессом")
    jobfile = state / "job.json"
    if jobfile.exists():
        job = release.load(jobfile)
        require(job.get("regional") == 1 and job["delivery_id"] == identity
                and job["digest_hash"] == plan["digest_hash"] and job["created"] == plan["created"],
                "Этот выпуск уже закреплён")
    for name in sorted(after, key=lambda k: k == CONTEXT):
        if present.get(name) != after[name]:
            replace_file(stage / name, repo / "data" / name, after[name])
    ctx = release.load(repo / "data" / CONTEXT)
    require(ctx["delivery_id"] == identity == region + ":" + ctx["issue_key"]
            and ctx.get("delivered_at") and data_hashes(repo / "data") == after
            and release.verify_digest(repo, ctx["issue_key"]) == plan["digest_hash"],
            "Неверный результат сборки")
    rev = site.publish(repo, region, root, writer=True)
    if not jobfile.exists():
        replace_file(stage / "render.json", state / "render.json", plan["report_hash"])
        snapshot = state / "published"
        snapshot.mkdir(mode=0o700, exist_ok=True)
        require(not snapshot.is_symlink(), "Недопустимый каталог снимка")
        files = {}
        for path in (root / region / rev / "data").glob("*.json"):
            if site.allowed("data/" + path.name):
                files[path.name] = site.file_hash(path)
                replace_file(path, snapshot / path.name, files[path.name])
        require(files["last_digest.json"] == plan["digest_hash"], "На сайте другой выпуск")
        release.save(jobfile, dict(regional=1, delivery_id=identity, created=plan["created"],
                     digest_hash=plan["digest_hash"], push_owner="vps", offline_ready=True,
                     push_revision=rev, snapshot=files))
        sync(state.parent)
    # Журнал закрывается только после долговечной передачи задания местному отправителю.
    with tempfile.TemporaryDirectory(dir=stage.parent) as done:
        stage.rename(Path(done) / "done")
        sync(stage.parent)


def deliver(repo, region, delivery_id=None, *, private=release.PRIVATE, root=site.ROOT):
    stage = repo / PENDING
    require(not stage.is_symlink(), "Подмена каталога выпуска")
    if stage.exists():
        identity = release.load(stage / "plan.json")["delivery_id"]
        require(delivery_id in (None, identity), "Ожидает другой выпуск")
    elif delivery_id:
        identity = delivery_id
    else:
        return
    require(identity.startswith(region + ":"), "Чужая доставка")
    state = private / "release-jobs" / region / sha256(identity.encode()).hexdigest()
    require(not state.is_symlink() and not state.parent.is_symlink(), "Подмена каталога доставки")
    with release.locked(state):
        if not stage.exists():
            require(not any(p.name != ".lock" for p in state.iterdir()),
                    "Найдены следы передачи выпуска, требуется сверка")
            prepare(repo, region, identity)
        commit(repo, region, state, identity, root=root)


def main():
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument("action", choices=["check", "recover", "publish", "deliver"])
    parser.add_argument("delivery_id", nargs="?")
    args = parser.parse_args()
    repo = Path.cwd()
    region = (repo / "REGION").read_text().strip()
    site.storage_identity(repo, region, check_data=not (
        args.action == "check" and (repo / RUNTIME / "parse_txn.json").exists()))
    require(os.environ.get("CM_IMPORT_SOURCE") == "vps", "Только региональный исполнитель VPS")
    if args.action == "check":
        return
    owner = release.load(repo / RUN / ".run.lock/owner.json")
    require(owner["pid"] == os.getppid(), "Нет блокировки родительского процесса")
    require(not any(os.path.lexists(repo / RUNTIME / name)
                    for name in ("parse_txn.json", "delivery_txn.json")),
            "Незавершённая транзакция")
    if args.action == "publish":
        require(not os.path.lexists(repo / PENDING), "Выпуск не завершён")
        site.publish(repo, region, writer=True)
    else:
        require(bool(args.delivery_id) == (args.action == "deliver"), "Неверная команда")
        deliver(repo, region, args.delivery_id)


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print("Региональная запись остановлена:", type(exc).__name__, file=sys.stderr)
        sys.exit(1)
