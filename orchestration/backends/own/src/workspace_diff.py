import base64
import hashlib
import io
import json
import os
import stat
import sys


def file_at(directory, name, mode):
    if stat.S_ISLNK(mode):
        target = os.readlink(os.fsencode(name), dir_fd=directory)
        blob = b"blob %d\0" % len(target) + target
        return io.BytesIO(target), {"Symlink": hashlib.sha1(blob, usedforsecurity=False).hexdigest()}
    if not stat.S_ISREG(mode):
        raise ValueError("diff requires regular files or symlinks")
    fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory)
    mode = os.fstat(fd).st_mode
    if not stat.S_ISREG(mode):
        os.close(fd)
        raise ValueError("diff requires regular files or symlinks")
    return os.fdopen(fd, "rb"), "Executable" if mode & 0o111 else "Regular"


def manifest(maximum, policy):
    paths = (iter_product_paths(policy) if policy is not None else
             [p for p in workspace_files() if not sensitive_path(p)])
    if maximum is not None and len(paths) > maximum:
        sys.exit(42)
    result = {}
    for path in paths:
        name = str(path)
        name.encode("utf-8")
        digest = hashlib.sha256()
        size = 0
        file, kind = open_path(name)
        with file:
            for chunk in iter(lambda: file.read(65536), b""):
                digest.update(chunk)
                size += len(chunk)
        result[name] = {"sha256": digest.hexdigest(), "size": size, "kind": kind}
    return result


def open_path(path):
    *parents, name = path.split("/")
    directory = os.open(".", os.O_DIRECTORY)
    try:
        for part in parents:
            child = os.open(part, os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=directory)
            os.close(directory)
            directory = child
        return file_at(directory, name, os.lstat(name, dir_fd=directory).st_mode)
    finally:
        os.close(directory)


def read_changed(paths, remaining):
    result = {}
    for path in paths:
        if any(part in ("", ".", "..") for part in path.split("/")):
            raise ValueError("diff requires workspace-relative paths")
        file, kind = open_path(path)
        with file:
            data = file.read(remaining + 1)
        remaining -= len(data)
        if remaining < 0:
            raise ValueError("diff changed files exceed transfer limit")
        result[path] = kind, base64.b64encode(data).decode("ascii")
    return result


if sys.argv[1] == "freeze":
    print(json.dumps(freeze_policy(**json.loads(read_policy_input(*sys.argv[2:])))))
elif sys.argv[1] == "files":
    print(json.dumps([str(p) for p in iter_product_paths(ArtifactPolicy.unpack(read_policy_input(*sys.argv[2:])))
                      if stat.S_ISREG(os.lstat(p).st_mode)]))
elif sys.argv[1] in ("manifest", "diagnostic"):
    policy = ArtifactPolicy.unpack(read_policy_input(*sys.argv[3:])) if sys.argv[1] == "manifest" else None
    print(json.dumps(manifest(int(sys.argv[2]) if sys.argv[2] else None, policy)))
else:
    print(json.dumps(read_changed(sys.argv[3:], int(sys.argv[2]))))
