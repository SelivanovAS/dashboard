"""Подготовить соседний каталог для отдельного хранения. Рабочий путь не переключает."""
import argparse
import json
import os
from pathlib import Path
import shutil
import stat
import subprocess
import sys
import tempfile

import program_release as release

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "ops/vps-run"))
import site_publish as site


def require(value, message):
    if not value:
        raise release.ReleaseError(message)


def idle(source):
    launcher = source / "ops/mac-local-run"
    for name in (".run.lock", ".runtime/parse_txn.json", ".runtime/delivery_txn.json",
                 ".runtime/regional-release"):
        require(not os.path.lexists(launcher / name), "Дождитесь окончания записи или восстановления")
    return launcher.stat().st_ctime_ns


def inventory(source, managed):
    """Отдельно от описи программы сверяем каждый посторонний и рабочий файл."""
    others = {}
    checked = set()
    for folder, dirs, names in os.walk(source, onerror=raise_error):
        current = Path(folder)
        if current == source and ".git" in dirs:
            dirs.remove(".git")
        for name in dirs + names:
            require(not (current / name).is_symlink(), "Ссылка в источнике")
        dirs[:] = [d for d in dirs if d not in {"__pycache__", ".pytest_cache"}]
        for filename in names:
            path = current / filename
            name = path.relative_to(source).as_posix()
            require(path.is_file() and name != ".git", "Необычный файл в источнике")
            if name in (site.STORAGE, release.LOCK):
                continue
            value = site.file_hash(path)
            if name in managed:
                record = managed[name]
                mode = "100755" if path.stat().st_mode & stat.S_IXUSR else "100644"
                require(record == {"sha256": value, "mode": mode}, "Изменён файл программы " + name)
                checked.add(name)
            else:
                others[name] = value
    require(checked == set(managed), "Отсутствует часть установленной программы")
    return others


def raise_error(error):
    raise error


def code_index(stage, package):
    """Одно локальное состояние программы для штатного архиватора, без связей с GitHub."""
    names = sorted([*package["files"], release.LOCK, site.STORAGE])
    env = dict(PATH=os.environ["PATH"], GIT_CONFIG_NOSYSTEM="1", GIT_CONFIG_GLOBAL=os.devnull,
               GIT_TERMINAL_PROMPT="0", LANG="C")

    def git(*args):
        return subprocess.run(["git", "-c", "core.hooksPath=" + os.devnull, *args],
                              cwd=stage, env=env, check=True, capture_output=True).stdout

    git("init", "-q", "--template=")
    (stage / ".git/info").mkdir(exist_ok=True)
    (stage / ".git/info/exclude").write_text("/*\n")
    git("add", "--force", "--", *names)
    git("-c", "user.name=Court Monitor", "-c", "user.email=bot@court-monitor.local",
        "commit", "-qm", "Программа " + package["release_id"])
    require(set(filter(None, git("ls-files", "-z").decode().split("\0"))) == set(names)
            and not git("remote").strip(), "Некорректная опись для резервного копирования")
    return git("rev-parse", "HEAD").decode().strip()


def prepare(source, package_dir, destination, pin):
    package = release.load_package(package_dir)
    region = package["region"]
    require(region in site.REGIONS and package["kind"] == "program"
            and package["release_id"] == pin and package["source_repo"] == "SelivanovAS/dashboard"
            and package["repository"] == "SelivanovAS/" + site.REGIONS[region]
            and "ops/vps-run/regional_store.py" in package["files"]
            and site.STORAGE not in package["files"], "Нужен проверенный пакет с региональным хранилищем")
    require(source.is_dir() and not source.is_symlink()
            and source.name == destination.name == site.REGIONS[region]
            and destination.parent.is_dir() and not os.path.lexists(destination)
            and not destination.resolve().is_relative_to(source.resolve())
            and not destination.resolve().is_relative_to(package_dir.resolve()), "Нужен отдельный новый каталог")
    generation = idle(source)
    old = release.read_json(release.fs_path(source, release.LOCK).read_bytes(), release.LOCK)
    release.validate_lock(old, region)
    require(old["repository"] == package["repository"] and old["kind"] == "program",
            "Паспорт исходной установки не совпал")
    if os.path.lexists(source / site.STORAGE):
        site.storage_identity(source, region)
    protected = inventory(source, old["files"])
    require(not (protected.keys() & package["files"].keys()), "Новый пакет замещает посторонние файлы")
    require({"data/cases.json", "data/cases_bank.json", "data/cases_bank_events.json",
             "data/cases_archive.json", "data/cases_bank_archive.json", "data/last_digest.json",
             "data/last_digest_context.json"} <= protected.keys(), "Неполная исходная картотека")
    with tempfile.TemporaryDirectory(dir=destination.parent) as temp:
        stage = Path(temp) / destination.name
        shutil.copytree(package_dir / "files", stage, symlinks=True)
        stage.chmod(0o700)
        (stage / release.LOCK).write_bytes(release.canonical(release.lock_from_package(package)))
        marker = dict(schema=1, region=region, release_id=pin)
        (stage / site.STORAGE).write_bytes(release.canonical(marker))
        # Создаём опись до появления в каталоге первых рабочих данных.
        require(not inventory(stage, package["files"]), "Неожиданное содержимое пакета")
        head = code_index(stage, package)
        for name in protected:
            target = stage / name
            target.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
            shutil.copy2(source / name, target)
        site.public_files(stage, region)
        require(inventory(stage, package["files"]) == protected
                and inventory(source, old["files"]) == protected
                and release.read_json((source / release.LOCK).read_bytes(), release.LOCK) == old
                and idle(source) == generation, "Параллельное изменение данных или программы")
        require(not os.path.lexists(destination), "Назначение уже занято")
        stage.rename(destination)
    return dict(region=region, release_id=pin, source_commit=package["source_commit"],
                local_head=head, data_files=sum(n.startswith("data/") for n in protected),
                preserved_files=len(protected), activated=False)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for arg in ("source", "package", "destination"):
        parser.add_argument(arg, type=Path)
    parser.add_argument("--release-id", required=True)
    options = parser.parse_args()
    print(json.dumps(prepare(options.source, options.package, options.destination, options.release_id)))
