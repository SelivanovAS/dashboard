"""Собрать файлы серверного API из одного исходного коммита. Без сети и установки."""
import argparse
from pathlib import Path
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
import program_release as release

# Состав каталога current на сервере. Тесты, рабочая SQLite и закрытая
# конфигурация находятся за его пределами и не входят в сборку.
API_FILES = (
    "cloudflare-worker/admin_page.js",
    "cloudflare-worker/import_gateway.js",
    "cloudflare-worker/package-lock.json",
    "cloudflare-worker/package.json",
    "cloudflare-worker/profile_lifecycle.js",
    "cloudflare-worker/worker.js",
    "server-api/bridge-contract.mjs",
    "server-api/cli.mjs",
    "server-api/data-index.mjs",
    "server-api/dispatch-queue.mjs",
    "server-api/github.mjs",
    "server-api/namespace-snapshot.mjs",
    "server-api/production-transports.mjs",
    "server-api/refresh-production-index.py",
    "server-api/regional.mjs",
    "server-api/runtime.mjs",
    "server-api/server.mjs",
    "server-api/state-tool.mjs",
    "server-api/store.mjs",
    "server-api/upload.py",
)
CONFIG = "cloudflare-worker/wrangler.toml"


def build_api(repo, source_sha, region, out):
    release.validate_region(region)
    release.full_commit(repo, source_sha)
    profile_dir = f"deployment/regions/{region}"
    profile_name = f"{profile_dir}/profile.json"
    region_name = f"{profile_dir}/files/REGION"
    mapping = {name: f"deployment/api/{name}" for name in API_FILES}
    mapping[CONFIG] = f"{profile_dir}/files/{CONFIG}"
    paths = {profile_name, region_name, *mapping.values()}
    files = release.read_git_files(repo, source_sha, paths)
    if set(files) != paths:
        raise release.ReleaseError(f"Неполная сборка API: {sorted(paths - files.keys())}")
    profile = release.read_json(files[profile_name]["content"], profile_name)
    if (profile.get("region") != region or files[region_name]["content"].decode().strip() != region
            or profile["files"].get(CONFIG) != mapping[CONFIG]
            or profile["files"].get("REGION") != region_name):
        raise release.ReleaseError("Профиль не соответствует территории API")

    out = Path(out)
    out.mkdir(parents=True, exist_ok=True)
    target = out / region
    if target.exists() or target.is_symlink():
        raise release.ReleaseError(f"Каталог API уже существует: {target}")
    manifest = {"region": region, "source_commit": source_sha, "files": {}}
    with tempfile.TemporaryDirectory(dir=out) as temporary:
        stage = Path(temporary) / region
        for name, source in mapping.items():
            item = files[source]
            path = stage / "files" / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(item["content"])
            path.chmod(0o755 if item["mode"] == "100755" else 0o644)
            manifest["files"][name] = release.record_of(item)
        (stage / "api-files.json").write_bytes(release.canonical(manifest))
        stage.rename(target)
    return manifest


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source-sha", required=True)
    parser.add_argument("--region", choices=release.REGIONS)
    parser.add_argument("--out", required=True, type=Path)
    args = parser.parse_args()
    for key in ([args.region] if args.region else release.REGIONS):
        result = build_api(ROOT, args.source_sha, key, args.out)
        print(key, result["source_commit"], len(result["files"]))
