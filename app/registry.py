"""Image reference parsing, pattern matching, and Registry v2 digest checks."""

from __future__ import annotations

import base64
import fnmatch
import re
import urllib.error
import urllib.parse
import urllib.request
import json
from dataclasses import dataclass
from typing import Any

MANIFEST_ACCEPT = ", ".join(
    [
        "application/vnd.oci.image.index.v1+json",
        "application/vnd.docker.distribution.manifest.list.v2+json",
        "application/vnd.oci.image.manifest.v1+json",
        "application/vnd.docker.distribution.manifest.v2+json",
        "application/vnd.docker.distribution.manifest.v1+json",
    ]
)


@dataclass(frozen=True)
class ImageRef:
    raw: str
    registry: str
    repository: str      # normalized (e.g. library/nginx)
    raw_repo: str        # without tag/digest as written (e.g. nginx or ghcr.io/foo/bar)
    tag: str
    digest: str | None
    is_pinned: bool

    @property
    def api_base(self) -> str:
        if self.registry in ("docker.io", "index.docker.io", "registry-1.docker.io"):
            return "https://registry-1.docker.io"
        scheme = "http" if _is_local_registry(self.registry) else "https"
        return f"{scheme}://{self.registry}"

    @property
    def full_ref(self) -> str:
        if self.is_pinned and self.digest and not self.tag:
            return f"{self.raw_repo}@{self.digest}"
        return f"{self.raw_repo}:{self.tag}"

    @property
    def pull_repo(self) -> str:
        """Repository string safe to pass to Docker Engine POST /images/create?fromImage=..."""
        return self.raw_repo


def _is_local_registry(host: str) -> bool:
    h = host.split(":", 1)[0].lower()
    return h in ("localhost", "127.0.0.1", "::1")


def _has_registry_host(first_component: str) -> bool:
    return (
        first_component == "localhost"
        or "." in first_component
        or ":" in first_component
    )


def parse_image_ref(ref: str) -> ImageRef:
    """Parse any Docker image reference into structured components."""
    raw = ref.strip()
    if not raw:
        raise ValueError("Empty image reference")

    digest: str | None = None
    without_digest = raw
    is_pinned = False

    if "@" in raw:
        without_digest, digest = raw.split("@", 1)
        is_pinned = True

    # Separate tag without confusing registry port (e.g. localhost:5000/app)
    last_slash = without_digest.rfind("/")
    last_colon = without_digest.rfind(":")
    if last_colon > last_slash:
        raw_repo = without_digest[:last_colon]
        tag = without_digest[last_colon + 1 :]
    else:
        raw_repo = without_digest
        tag = "" if is_pinned else "latest"

    parts = raw_repo.split("/", 1)
    if len(parts) == 2 and _has_registry_host(parts[0]):
        registry = parts[0]
        repository = parts[1]
    else:
        registry = "docker.io"
        repository = raw_repo if "/" in raw_repo else f"library/{raw_repo}"

    if registry == "index.docker.io":
        registry = "docker.io"

    return ImageRef(
        raw=raw,
        registry=registry,
        repository=repository,
        raw_repo=raw_repo,
        tag=tag or ("latest" if not is_pinned else ""),
        digest=digest,
        is_pinned=is_pinned,
    )


def match_image_pattern(image_ref: str, pattern: str) -> bool:
    """Match an image reference against a glob pattern.

    Supports flexible matching:
      - Exact or glob on full ref: 'nginx:latest', 'ghcr.io/myorg/*:main', 'linuxserver/*'
      - Repo-only pattern without tag matches any tag: 'nginx' matches 'nginx:latest' and 'nginx:1.27'
      - Normalized matching for Docker Hub official images: 'library/nginx:*' matches 'nginx:latest'
    """
    pat = pattern.strip().lower()
    if not pat:
        return False

    try:
        parsed = parse_image_ref(image_ref)
    except ValueError:
        return fnmatch.fnmatchcase(image_ref.lower(), pat)

    candidates = {
        image_ref.lower(),
        parsed.full_ref.lower(),
        parsed.raw_repo.lower(),
        f"{parsed.registry}/{parsed.repository}:{parsed.tag}".lower()
        if parsed.tag
        else f"{parsed.registry}/{parsed.repository}".lower(),
        f"{parsed.registry}/{parsed.repository}".lower(),
        f"{parsed.repository}:{parsed.tag}".lower()
        if parsed.tag
        else parsed.repository.lower(),
        parsed.repository.lower(),
    }

    # If pattern has no explicit tag (and no wildcard in tag position), allow matching repo only
    for cand in candidates:
        if fnmatch.fnmatchcase(cand, pat):
            return True
    return False


def _parse_www_authenticate(header_value: str) -> tuple[str, dict[str, str]]:
    """Parse WWW-Authenticate Bearer challenge header."""
    parts = header_value.strip().split(" ", 1)
    if len(parts) != 2:
        return parts[0].lower(), {}
    scheme = parts[0].lower()
    params: dict[str, str] = {}
    for m in re.finditer(r'(\w+)="([^"]*)"', parts[1]):
        params[m.group(1)] = m.group(2)
    return scheme, params


def _fetch_bearer_token(
    challenge_params: dict[str, str],
    auth: dict[str, str] | None = None,
    timeout: float = 15.0,
) -> str | None:
    realm = challenge_params.get("realm")
    if not realm:
        return None
    query: dict[str, str] = {}
    if challenge_params.get("service"):
        query["service"] = challenge_params["service"]
    if challenge_params.get("scope"):
        query["scope"] = challenge_params["scope"]
    url = realm
    if query:
        sep = "&" if "?" in realm else "?"
        url = f"{realm}{sep}{urllib.parse.urlencode(query)}"

    headers: dict[str, str] = {"User-Agent": "docker-updater/1.0"}
    if auth and auth.get("username") and auth.get("password"):
        raw = f"{auth['username']}:{auth['password']}".encode("utf-8")
        headers["Authorization"] = f"Basic {base64.b64encode(raw).decode('ascii')}"

    req = urllib.request.Request(url, headers=headers, method="GET")
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        data = json.loads(resp.read().decode("utf-8"))
        return data.get("token") or data.get("access_token")


def fetch_remote_digest(
    image_ref: str,
    *,
    auth: dict[str, str] | None = None,
    timeout: float = 15.0,
) -> str | None:
    """Query Docker Registry v2 API via HEAD to get the remote manifest digest.

    Returns 'sha256:...' or None if unavailable.
    """
    parsed = parse_image_ref(image_ref)
    if parsed.is_pinned and parsed.digest:
        return parsed.digest

    url = f"{parsed.api_base}/v2/{parsed.repository}/manifests/{urllib.parse.quote(parsed.tag, safe='')}"
    headers = {
        "Accept": MANIFEST_ACCEPT,
        "User-Agent": "docker-updater/1.0",
    }

    def _do_head(extra_headers: dict[str, str] | None = None) -> tuple[int, Any]:
        h = dict(headers)
        if extra_headers:
            h.update(extra_headers)
        req = urllib.request.Request(url, headers=h, method="HEAD")
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return resp.status, resp.headers
        except urllib.error.HTTPError as err:
            return err.code, err.headers

    status, resp_headers = _do_head()
    if status == 401 and resp_headers:
        challenge = resp_headers.get("WWW-Authenticate") or ""
        scheme, params = _parse_www_authenticate(challenge)
        if scheme == "bearer":
            token = _fetch_bearer_token(params, auth=auth, timeout=timeout)
            if token:
                status, resp_headers = _do_head({"Authorization": f"Bearer {token}"})
        elif scheme == "basic" and auth and auth.get("username"):
            raw = f"{auth['username']}:{auth.get('password', '')}".encode("utf-8")
            status, resp_headers = _do_head(
                {"Authorization": f"Basic {base64.b64encode(raw).decode('ascii')}"}
            )

    if status == 200 and resp_headers:
        digest = resp_headers.get("Docker-Content-Digest")
        if digest:
            return digest.strip()
    return None


def extract_local_digests(image_info: dict[str, Any]) -> set[str]:
    """Extract normalized sha256 digests from Docker image inspect RepoDigests."""
    digests: set[str] = set()
    for entry in image_info.get("RepoDigests") or []:
        if "@" in entry:
            digests.add(entry.split("@", 1)[1].strip())
    return digests
