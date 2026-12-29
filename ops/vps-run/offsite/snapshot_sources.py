"""Согласованные снимки региональных баз для резервирования. Без записи в исходные базы."""
from contextlib import closing, contextmanager
import json
import os
import sqlite3
import time
from pathlib import Path

REGIONS = {
    "hmao": "dashboard",
    "sverdlovsk_yanao": "dashboard-ural",
    "bashkortostan": "dashboard-bashkortostan",
    "tyumen": "dashboard-tyumen",
}


def api_snapshot(source: Path, seconds=10, max_bytes=64 * 1024**2, *, transform=None):
    """Возвращает самодостаточную базу без зависимости от внешних WAL/SHM."""
    if source.is_symlink() or not source.is_file() or source.stat().st_size == 0:
        raise ValueError("Ошибка исходной базы")
    deadline = time.monotonic() + seconds

    def limit(status, remaining, total):
        if total * block_size > max_bytes or time.monotonic() > deadline:
            raise RuntimeError("Превышен бюджет снимка")

    with closing(sqlite3.connect(source.resolve().as_uri() + "?mode=ro",
                                 uri=True, timeout=0.25)) as src, \
            closing(sqlite3.connect(":memory:")) as snap:
        src.execute("PRAGMA query_only=ON")
        src.execute("PRAGMA temp_store=MEMORY")
        snap.execute("PRAGMA temp_store=MEMORY")
        block_size = src.execute("PRAGMA page_size").fetchone()[0]
        limit(0, 0, src.execute("PRAGMA page_count").fetchone()[0])
        src.backup(snap, pages=128, progress=limit, sleep=0.025)
        validate_db(snap)
        if transform is not None:
            transform(snap)
            validate_db(snap)
        return snap.serialize()


def validate_db(db):
    if db.execute("PRAGMA integrity_check").fetchall() != [("ok",)]:
        raise ValueError("Повреждена база")
    if db.execute("PRAGMA foreign_key_check").fetchone() is not None:
        raise ValueError("Нарушены связи")
    if not db.execute("SELECT count(*) FROM sqlite_schema WHERE type='table' "
                      "AND name NOT LIKE 'sqlite_%'").fetchone()[0]:
        raise ValueError("Нет таблиц приложения")


def checked_files(root: Path, region: str):
    """Не пропускает скрытые очереди и годовые архивы. Только обычные файлы."""
    repo = root / REGIONS[region]
    passport = repo / ".program-release.json"
    if passport.is_symlink() or json.loads(passport.read_bytes())["region"] != region:
        raise ValueError("Чужой паспорт установки")
    data = repo / "data"
    if data.is_symlink() or not data.is_dir():
        raise ValueError("Нет каталога картотеки")
    files = {}
    for item in sorted(data.rglob("*")):
        if item.is_symlink() or not (item.is_file() or item.is_dir()):
            raise ValueError("Неожиданный тип файла")
        if item.is_file():
            stat = item.stat()
            files[item.relative_to(data).as_posix()] = (stat.st_dev, stat.st_ino,
                                                       stat.st_size, stat.st_mtime_ns)
    core = {"cases.json", "cases_bank.json", "cases_bank_events.json",
            "cases_archive.json", "cases_bank_archive.json", "last_digest.json"}
    if not core <= files.keys() or any(files[k][2] <= 0 for k in core):
        raise ValueError("Неполная картотека")
    return files


def _run_state(repo: Path):
    """Только наблюдение. Не захватываем и не снимаем рабочую блокировку."""
    run = repo / "ops/mac-local-run"
    if (repo.is_symlink() or (repo / "ops").is_symlink() or run.is_symlink()
            or not run.is_dir() or os.path.lexists(run / ".run.lock")):
        raise RuntimeError("Регион занят или недоступен для снимка")
    # Создание и снятие .run.lock меняют каталог, даже если запуск успел завершиться.
    def state(path):
        st = path.lstat()
        return st.st_dev, st.st_ino, st.st_mtime_ns, st.st_ctime_ns
    return state(run), state(repo / ".program-release.json")


@contextmanager
def capture_window(root: Path, region: str):
    """Результат можно использовать только после успешного выхода из контекста."""
    repo = root / REGIONS[region]
    initial = _run_state(repo)
    initial_files = checked_files(root, region)
    yield initial_files.copy()
    if checked_files(root, region) != initial_files or _run_state(repo) != initial:
        raise RuntimeError("Во время снимка изменилась установка или начался рабочий запуск")


def preflight(root: Path, api: Path):
    """Проба без загрузки в облако. В выводе только счётчики."""
    result = {}
    for region in REGIONS:
        with capture_window(root, region) as before:
            size = sum(item[2] for item in before.values())
            blob = api_snapshot(api / region / "state" / "state.sqlite")
            db_size = len(blob)
            del blob
        result[region] = dict(files=len(before), data_bytes=size, sqlite_bytes=db_size)
    return result


if __name__ == "__main__":
    print(json.dumps(preflight(Path("/opt/court-monitor"), Path("/srv/projects/sbersud/api"))))
