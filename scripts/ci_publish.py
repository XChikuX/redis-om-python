"""Create the GitHub release for the current version and wait for the PyPI publish run.

Exits non-zero if the publish run fails, so `make upload` can fall back to twine.
"""

import json
import subprocess
import sys
import time
import urllib.error
import urllib.request

REPO = "XChikuX/redis-om-python"
WORKFLOW = "pypi-publish.yaml"
POLL_SECONDS = 20
TIMEOUT_SECONDS = 60 * 60


def gh_token():
    cred = subprocess.run(
        ["git", "credential", "fill"],
        input="protocol=https\nhost=github.com\n\n",
        capture_output=True,
        text=True,
    )
    for line in cred.stdout.splitlines():
        if line.startswith("password="):
            return line[len("password="):]
    sys.exit("no GitHub credentials available via git credential helper")


def api(token, url, payload=None):
    req = urllib.request.Request(
        url,
        data=json.dumps(payload).encode() if payload is not None else None,
        headers={
            "Authorization": f"Bearer {token}",
            "Accept": "application/vnd.github+json",
            "Content-Type": "application/json",
            "User-Agent": "make-upload",
        },
        method="POST" if payload is not None else "GET",
    )
    try:
        with urllib.request.urlopen(req) as r:
            return json.load(r)
    except urllib.error.HTTPError as e:
        body = e.read().decode(errors="replace")
        print(f"GitHub API {e.code} on {url}: {body[:300]}", file=sys.stderr)
        raise


def release_body(version, token):
    compare = f"https://github.com/{REPO}/compare/"
    try:
        tags = subprocess.run(
            ["git", "tag", "--list", "v*", "--sort=-v:refname"],
            capture_output=True, text=True, check=True,
        ).stdout.split()
        prev = next(t for t in tags if t != f"v{version}")
        compare += f"{prev}...v{version}"
        log = subprocess.run(
            ["git", "--no-pager", "log", "--oneline", f"{prev}..HEAD"],
            capture_output=True, text=True, check=True,
        ).stdout.strip()
        commits = "\n".join(f"- {line}" for line in log.splitlines())
        header = f"# v{version}\n\n## Commits since {prev}\n\n{commits}\n"
    except StopIteration:
        header = f"# v{version}\n"
        compare += f"v{version}"
    return f"{header}\n**Full changelog**: {compare}\n"


def ensure_release(token, version):
    tag = f"v{version}"
    existing = api(
        token,
        f"https://api.github.com/repos/{REPO}/releases/tags/{tag}",
    )
    if isinstance(existing, dict) and existing.get("id"):
        print(f"release {tag} already exists: {existing['html_url']}")
        return existing["html_url"]
    release = api(
        token,
        f"https://api.github.com/repos/{REPO}/releases",
        {
            "tag_name": tag,
            "target_commitish": "main",
            "name": tag,
            "body": release_body(version, token),
            "draft": False,
            "prerelease": False,
            "make_latest": "true",
        },
    )
    print(f"created release: {release['html_url']}")
    return release["html_url"]


def wait_for_run(token, version):
    tag = f"v{version}"
    deadline = time.monotonic() + TIMEOUT_SECONDS
    run_id = None
    while time.monotonic() < deadline:
        runs = api(
            token,
            f"https://api.github.com/repos/{REPO}/actions/workflows/{WORKFLOW}/runs"
            f"?event=release&per_page=5",
        )
        for run in runs.get("workflow_runs", []):
            if run["head_branch"] == tag:
                run_id = run["id"]
                if run["status"] == "completed":
                    return run["conclusion"], run["html_url"]
                break
        print(f"waiting for publish run of {tag} ({POLL_SECONDS}s)...")
        time.sleep(POLL_SECONDS)
    return "timeout", None


def main():
    version = subprocess.run(
        ["uv", "version", "--short"], capture_output=True, text=True, check=True
    ).stdout.strip()
    print(f"version: {version}")
    token = gh_token()
    ensure_release(token, version)
    conclusion, url = wait_for_run(token, version)
    print(f"publish run: {conclusion} {url or '(no run found)'}")
    if conclusion != "success":
        sys.exit(1)


if __name__ == "__main__":
    main()
