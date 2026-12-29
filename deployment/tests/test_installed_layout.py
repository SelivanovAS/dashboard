"""Проверка распределения программ и API по профилям установок 29.12.2026."""
from pathlib import Path
import json
import sys

import pytest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "deployment"))
import build_api


@pytest.mark.parametrize("region", build_api.release.REGIONS)
def test_variant_and_server_api_are_separate(region):
    manifest = json.loads((ROOT / "deployment/manifest.json").read_bytes())
    profile = json.loads((ROOT / f"deployment/regions/{region}/profile.json").read_bytes())
    common = set(manifest["common_files"])
    overrides = profile["files"]
    special = {
        "app.js", "sberbank_dashboard.html", "styles.css",
        "ops/vps-run/install_site_nginx.py", "scripts/tests/test_watchlist_profiles.py",
    }
    expected = special if region in {"sverdlovsk_yanao", "bashkortostan"} else set()
    assert common & overrides.keys() == expected
    for name in expected:
        assert overrides[name] == f"deployment/variants/ural-bashkortostan/{name}"
    assert "ops/vps-run/regional_store.py" in common
    assert not any(p.startswith(("deployment/api/", "server-api/"))
                   for p in common | set(overrides) | set(overrides.values()))


def test_api_includes_only_the_runtime_modules_and_its_worker():
    root = ROOT / "deployment/api"
    files = set(build_api.API_FILES)
    assert len(files) == len(build_api.API_FILES)
    assert all((root / name).is_file() for name in files)
    assert files == {
        p.relative_to(root).as_posix()
        for folder in ("server-api", "cloudflare-worker")
        for p in (root / folder).iterdir()
        if p.is_file() and p.suffix in {".js", ".mjs", ".json", ".py"}
    }
    assert json.loads((root / "cloudflare-worker/package.json").read_bytes())["type"] == "module"
