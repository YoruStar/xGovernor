"""Product paths. Also embedded verbatim in the isolated workspace helpers."""

import base64
import hashlib
import json
import os
import re
import stat
import subprocess
import tempfile
import zlib
from pathlib import Path, PurePosixPath

ORACLE_DIRECTORY = ".xgovernor"
CACHE_DIRECTORIES = frozenset({
    "__pycache__", ".mypy_cache", ".pytest_cache", ".hypothesis", ".venv", "venv", "node_modules",
})
_SCRATCH_DIRECTORY = re.compile(r"mcts-(?:solver|verify)\.[A-Za-z0-9]{6}")


def _unsafe_path(path):
    parts = path.parts
    return (path.is_absolute() or ".." in parts or not parts
            or any(part.lower() == ".git" for part in parts))


def private_path(path, *, directory=False):
    parts = path.parts
    directories = parts if directory else parts[:-1]
    return (
        _unsafe_path(path)
        or parts[0] in (ORACLE_DIRECTORY, ".mcts")
        or any(_SCRATCH_DIRECTORY.fullmatch(part) for part in directories)
    )


def sensitive_path(path):
    # Keep explicit includes within the workspace package's sensitive-file boundary.
    name = path.name
    return (
        name == ".env" or name.startswith(".env.")
        or name in {"id_rsa", "id_ed25519", "credentials", "credentials.json",
                    "application_default_credentials.json"}
        or name.lower() in {"pem", "key", "p12", "pfx"}
        or name.lower().endswith((".pem", ".key", ".p12", ".pfx"))
        or any(part in {".ssh", ".aws", ".azure", ".gcloud"} for part in path.parts)
        or path.parts[:2] == (".config", "gcloud")
    )


def _ignored(paths, rules, repositories):
    if not rules or not paths:
        return set()
    if not repositories:
        return _repository_ignored(paths, rules)

    def owner(path):
        return next((parent for parent in path.parents if parent in repositories), PurePosixPath("."))

    by_repo = {}
    for name, content in rules.items():
        path = PurePosixPath(name)
        root = owner(path)
        by_repo.setdefault(root, {})[str(path.relative_to(root))] = content
    candidates = {}
    for path in paths:
        root = owner(path)
        if root in by_repo:
            candidates.setdefault(root, set()).add(path.relative_to(root))
    return {root / p for root, group in candidates.items()
            for p in _repository_ignored(group, by_repo[root])}


def _repository_ignored(paths, rules):
    """Ask Git about file names only, with no candidate files, index or user config."""
    env = {"PATH": os.defpath, "GIT_CONFIG_NOSYSTEM": "1", "GIT_CONFIG_GLOBAL": os.devnull}
    with tempfile.TemporaryDirectory() as root:
        subprocess.run(["git", "init", "-q", "--template="], cwd=root, env=env, check=True)
        for name, content in rules.items():
            path = PurePosixPath(name)
            # workspace_files already checked privacy relative to the workspace root.
            if _unsafe_path(path) or path.name != ".gitignore":
                raise ValueError("invalid frozen ignore path")
            # Never reconstruct a directory where the candidate has a leaf.
            if any(parent in paths for parent in path.parents):
                continue
            target = Path(root, path)
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(base64.b64decode(content))
        # Prefix even colon-leading paths so Git treats them literally.
        result = subprocess.run(
            ["git", "-c", "core.excludesFile=/dev/null", "check-ignore", "--no-index", "-z", "--stdin"],
            cwd=root, env=env,
            input=b"".join(b"./" + os.fsencode(p) + b"\0" for p in paths),
            stdout=subprocess.PIPE,
        )
        if result.returncode not in (0, 1):
            result.check_returncode()
        return {PurePosixPath(os.fsdecode(p)) for p in result.stdout.split(b"\0") if p}


def _matches(path, entries):
    return path in entries or any(parent in entries for parent in path.parents)


class ArtifactPolicy:
    def __init__(self, options=None, rules=None, protected=(), repositories=(), environment_roots=()):
        options = options or {}
        self.includes = frozenset(map(PurePosixPath, options.get("include_new_paths", ())))
        self.ignores = frozenset(map(PurePosixPath, options.get("ignore_new_paths", ())))
        self.rules = rules or {}
        self.repositories = frozenset(map(PurePosixPath, repositories))
        self.protected = frozenset(map(PurePosixPath, protected))
        self._environment_roots = frozenset(map(PurePosixPath, environment_roots))

    @property
    def environment_roots(self):
        return self._environment_roots

    def in_environment(self, path):
        return bool(self.environment_roots) and _matches(path, self.environment_roots)

    def keep(self, paths):
        kept, new = set(), set()
        for path in paths:
            if private_path(path) or self.in_environment(path):
                continue
            if path in self.protected:
                kept.add(path)
            elif sensitive_path(path):
                continue
            elif _matches(path, self.includes):
                kept.add(path)
            elif not _matches(path, self.ignores) and not CACHE_DIRECTORIES.intersection(path.parts[:-1]):
                new.add(path)
        return kept | (new - _ignored(new, self.rules, self.repositories))

    def prune(self, directory):
        if private_path(directory, directory=True) or self.in_environment(directory):
            return True
        if directory.name not in CACHE_DIRECTORIES:
            return False
        return not (_matches(directory, self.includes)
                    or any(directory in p.parents for p in (*self.includes, *self.protected)))

    @classmethod
    def unpack(cls, encoded):
        data = zlib.decompress(base64.b64decode(encoded, validate=True))
        return cls(**json.loads(data))


def _raise_walk_error(error):
    raise error


def workspace_files(policy=None, *, repositories=None):
    """List leaf entries without following symlinks, including links to directories."""
    for parent, dirs, files, fd in os.fwalk(".", onerror=_raise_walk_error):
        root = PurePosixPath(parent)
        if repositories is not None and root.parts and (".git" in dirs or ".git" in files):
            repositories.add(str(root))
        for name in dirs[:]:
            directory = root / name
            if policy and directory in policy.environment_roots:
                dirs.remove(name)
            elif stat.S_ISLNK(os.stat(name, dir_fd=fd, follow_symlinks=False).st_mode):
                dirs.remove(name)
                files.append(name)
            # During freeze cache directories can still contain tracked files and ignore rules.
            elif (policy.prune(directory) if policy and repositories is None
                  else private_path(directory, directory=True)):
                dirs.remove(name)
        for name in files:
            path = root / name
            if not private_path(path) and not (policy and policy.in_environment(path)):
                yield path


def freeze_policy(options, tracked=None, repositories=(), environment_roots=()):
    """Use the original index for identity and the actual input for ignore files."""
    repositories = set(repositories)
    policy = ArtifactPolicy(options, environment_roots=environment_roots)
    roots = policy.environment_roots
    if roots:
        if (any(private_path(root, directory=True) or any(p in roots for p in root.parents)
                for root in roots)
                or any(policy.in_environment(PurePosixPath(p)) for p in repositories)):
            raise ValueError("invalid environment roots")
        if any(policy.in_environment(p) for p in policy.includes) or any(
                _matches(root, policy.includes) for root in roots):
            raise ValueError("environment roots conflict with include_new_paths")
    files = set(workspace_files(policy, repositories=repositories))
    if tracked is None and os.path.lexists(".git"):
        tracked = []
        for root in [".", *sorted(repositories)]:
            index = subprocess.check_output([
                "git", "-C", root, "-c", "core.fsmonitor=false", "ls-files", "--cached", "-z",
            ])
            tracked.extend(PurePosixPath(root, p) for p in index.decode("utf-8").split("\0")[:-1])
    original = files if tracked is None else set(map(PurePosixPath, tracked))
    if roots and (any(policy.in_environment(p) for p in original)
                  or any(_matches(root, original) for root in roots)):
        raise ValueError("environment roots conflict with tracked files")
    rules = {}
    for path in sorted(files):
        if path.name == ".gitignore" and stat.S_ISREG(os.lstat(path).st_mode):
            rules[str(path)] = base64.b64encode(Path(path).read_bytes()).decode("ascii")
    # Only exceptions to the immutable new-file decision need to cross exec boundaries.
    policy = ArtifactPolicy(options, rules, repositories=repositories, environment_roots=roots)
    protected = original - policy.keep(original)
    data = json.dumps(dict(options=options, rules=rules, protected=sorted(map(str, protected)),
                           repositories=sorted(repositories), environment_roots=sorted(map(str, roots))))
    return base64.b64encode(zlib.compress(data.encode())).decode("ascii")


def read_policy_input(path, digest):
    """Verify staged bytes before using any paths or options from them."""
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, "rb") as stream:
        if not stat.S_ISREG(os.fstat(fd).st_mode):
            raise ValueError("expected regular policy input")
        os.unlink(path)
        data = stream.read()
    if hashlib.sha256(data).hexdigest() != digest:
        raise ValueError("artifact policy input changed")
    return data


def iter_product_paths(policy):
    return sorted(policy.keep(workspace_files(policy)))
