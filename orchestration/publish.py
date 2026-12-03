"""Build a candidate for the existing Hobby project, then promote it."""

import json
import os
import shutil
import subprocess
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.parse import urlsplit
from urllib.request import urlopen

from orchestration.sources import read_json

VERCEL = ("npx", "--yes", "vercel@68.5.0")


def vercel(cwd, *args):
    return subprocess.run([*VERCEL, *args], cwd=cwd, text=True, stdout=subprocess.PIPE, check=True).stdout


def public_url(value):
    parsed = urlsplit(value)
    if parsed.scheme != "https" or not parsed.netloc or parsed.username or parsed.password:
        raise ValueError("Expected an HTTPS Vercel URL")
    return value.rstrip("/")


def deploy(root, assets, production_url):
    """Require the existing linked project and a ready build before switching its domain."""
    frontend = root / "frontend"
    link = read_json(frontend / ".vercel" / "project.json")
    if not all(link.get(key) for key in ("projectId", "orgId")):
        raise ValueError("Link frontend to the existing Vercel Hobby project before enabling publication")
    if not os.environ.get("VERCEL_TOKEN"):
        raise ValueError("Automated publication requires VERCEL_TOKEN in the scheduler environment")
    production_url = public_url(production_url)
    teams = json.loads(vercel(frontend, "api", "/v2/teams", "--raw"))["teams"]
    team = next((team for team in teams if team["id"] == link["orgId"]), None)
    if not team or team.get("billing", {}).get("plan") != "hobby":
        raise ValueError("The linked Vercel project's Hobby plan could not be verified")

    expected = read_json(assets / "manifest.json")
    with TemporaryDirectory(prefix="flight-vercel-") as directory:
        candidate = Path(directory)
        shutil.copytree(frontend, candidate, dirs_exist_ok=True, ignore=shutil.ignore_patterns(
            ".DS_Store", ".env*", ".git", ".next", ".vercel", "node_modules", "out", "*.tsbuildinfo", "data",
        ))
        shutil.copytree(assets, candidate / "public" / "data")
        (candidate / ".vercel").mkdir()
        shutil.copyfile(frontend / ".vercel" / "project.json", candidate / ".vercel" / "project.json")
        result = json.loads(vercel(candidate, "deploy", "--prod", "--skip-domain", "--yes", "--json"))
        deployment = result.get("deployment", {})
        if result.get("status") != "ok" or deployment.get("readyState") != "READY":
            raise ValueError("Vercel did not build a ready candidate. The public domain was not promoted.")
        dashboard = public_url(deployment["url"])
        vercel(candidate, "promote", dashboard, "--yes")

    request = f"{production_url}/data/manifest.json?release={expected['releaseId']}"
    with urlopen(request, timeout=30) as response:
        published = json.load(response)
    if published != expected:
        raise ValueError("The manifest at the public domain could not be verified after promotion")
    return {"release_id": expected["releaseId"], "url": production_url, "deployment_id": deployment["id"]}
