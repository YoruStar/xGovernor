#!/usr/bin/python3
"""Trusted full-scope collector with a bounded, separately owned report object."""
import argparse
import base64
import hashlib
import json
import os
import stat
import time
import zlib


def digest(data):
    return 'sha256:' + hashlib.sha256(data).hexdigest()


def canonical(value):
    return json.dumps(value, ensure_ascii=False, separators=(',', ':')).encode()


def privileges():
    fields = {}
    with open('/proc/self/status') as status:
        for line in status:
            if ':' in line:
                key, value = line.split(':', 1)
                fields[key] = value.strip()
    if (os.getresuid() != (65534,) * 3 or os.getresgid() != (65534,) * 3
            or os.getgroups() or fields['NoNewPrivs'] != '1'
            or any(int(fields[key], 16) for key in
                   ['CapInh', 'CapPrm', 'CapEff', 'CapBnd', 'CapAmb'])):
        raise ValueError('collector privilege mismatch')


def collect(root, binding, limits, deadline_ms):
    started = time.monotonic()
    end = min(time.time() * 1000 + limits['timeout_ms'], deadline_ms)
    entries, groups = [], {}
    total = 0
    entry_bytes = 0

    def budget():
        if time.time() * 1000 >= end:
            raise ValueError('collector deadline exceeded')

    def metadata(descriptor, name, initial, is_link=False):
        # Both ACL forms are represented by Linux xattr names. Failure to
        # enumerate is an error, including on filesystems without xattr support.
        if is_link:
            path = b'/proc/self/fd/' + str(descriptor).encode() + b'/' + name
            names = os.listxattr(path, follow_symlinks=False)
        else:
            names = os.listxattr(descriptor)
        if names:
            raise ValueError('unreviewed ACL or xattr present')
        scan = dict(mode=initial.st_mode, uid=initial.st_uid, gid=initial.st_gid,
                    size=initial.st_size, inode=initial.st_ino,
                    mtime_ns=initial.st_mtime_ns, ctime_ns=initial.st_ctime_ns)
        return digest(canonical(scan))

    def same(a, b):
        return (a.st_dev, a.st_ino, a.st_mode, a.st_uid, a.st_gid, a.st_size,
                a.st_mtime_ns, a.st_ctime_ns) == (
                    b.st_dev, b.st_ino, b.st_mode, b.st_uid, b.st_gid, b.st_size,
                    b.st_mtime_ns, b.st_ctime_ns)

    def visit(parent, name, path):
        nonlocal total, entry_bytes
        budget()
        if len(entries) >= limits['max_entries']:
            raise ValueError('entry budget exceeded')
        initial = os.stat(name, dir_fd=parent, follow_symlinks=False)
        mode = initial.st_mode
        kind = ('directory' if stat.S_ISDIR(mode) else 'file' if stat.S_ISREG(mode)
                else 'symlink' if stat.S_ISLNK(mode) else 'character' if stat.S_ISCHR(mode)
                else 'block' if stat.S_ISBLK(mode) else None)
        if kind is None:
            raise ValueError('unsupported file type')
        entry = dict(path_bytes=base64.b64encode(path).decode(), kind=kind,
                     mode=mode, uid=initial.st_uid, gid=initial.st_gid,
                     size=None, content_sha256=None, symlink_target_bytes=None,
                     device=None, hardlink_group=None, mtime_ns=initial.st_mtime_ns,
                     acl_scan='absent', xattr_names=[], metadata_scan_digest='')
        descriptor = None
        try:
            if kind in ('directory', 'file'):
                descriptor = os.open(name, os.O_RDONLY | os.O_NOFOLLOW
                                     | (os.O_DIRECTORY if kind == 'directory' else 0),
                                     dir_fd=parent)
                if not same(initial, os.fstat(descriptor)):
                    raise ValueError('object changed while opening')
                entry['metadata_scan_digest'] = metadata(descriptor, None, initial)
            elif kind == 'symlink':
                entry['metadata_scan_digest'] = metadata(parent, name, initial, True)
            else:
                # O_PATH avoids opening device drivers. xattr lookup is rooted
                # in the already held directory and verified again below.
                names = os.listxattr(b'/proc/self/fd/' + str(parent).encode()
                                     + b'/' + name, follow_symlinks=False)
                if names:
                    raise ValueError('unreviewed device metadata')
                entry['metadata_scan_digest'] = digest(canonical(dict(mode=mode, device=initial.st_rdev)))
                entry['device'] = initial.st_rdev
            if kind == 'file':
                if initial.st_size > limits['max_file_bytes']:
                    raise ValueError('declared file size exceeds budget')
                h = hashlib.sha256()
                read = 0
                while True:
                    budget()
                    chunk = os.read(descriptor, 65536)
                    if not chunk:
                        break
                    read += len(chunk)
                    total += len(chunk)
                    if read > limits['max_file_bytes'] or total > limits['max_total_content_bytes']:
                        raise ValueError('complete content budget exceeded')
                    h.update(chunk)
                if read != initial.st_size or not same(initial, os.fstat(descriptor)):
                    raise ValueError('file changed or read incomplete')
                entry['size'] = read
                entry['content_sha256'] = 'sha256:' + h.hexdigest()
                if initial.st_nlink > 1:
                    groups.setdefault((initial.st_dev, initial.st_ino), []).append(entry)
            elif kind == 'symlink':
                target = os.readlink(name, dir_fd=parent)
                entry['symlink_target_bytes'] = base64.b64encode(target).decode()
            entry_bytes += len(canonical(entry)) + 1
            if entry_bytes > limits['max_manifest_bytes']:
                raise ValueError('complete manifest budget exceeded')
            entries.append(entry)
            if kind == 'directory':
                before = sorted(os.fsencode(n) for n in os.listdir(descriptor))
                for child in before:
                    visit(descriptor, child, path + (b'/' if path else b'') + child)
                if before != sorted(os.fsencode(n) for n in os.listdir(descriptor)):
                    raise ValueError('directory changed during collection')
            if not same(initial, os.stat(name, dir_fd=parent, follow_symlinks=False)):
                raise ValueError('metadata changed during collection')
        finally:
            if descriptor is not None:
                os.close(descriptor)

    # The configured scope is a directory in the exact Child view. Never follow
    # its final component and never enumerate a similarly named host checkout.
    root = os.fsencode(root)
    parent_path, name = os.path.split(root.rstrip(b'/'))
    parent = os.open(parent_path or b'.', os.O_RDONLY | os.O_DIRECTORY)
    try:
        visit(parent, name, b'')
    finally:
        os.close(parent)
    for grouped in groups.values():
        leader = min(base64.b64decode(e['path_bytes']) for e in grouped)
        label = base64.b64encode(leader).decode()
        for e in grouped:
            e['hardlink_group'] = label
    entries.sort(key=lambda e: base64.b64decode(e['path_bytes']))
    report = dict(schema_version=1, rules_version=1, binding=binding, entries=entries)
    data = canonical(report)
    if len(data) > limits['max_manifest_bytes']:
        raise ValueError('complete manifest budget exceeded')
    budget()
    return data, dict(entries=len(entries), bytes=len(data), sha256=digest(data),
                      content_bytes=total, elapsed_seconds=time.monotonic() - started)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('mode', choices=['collect', 'page'])
    parser.add_argument('--config', required=True)
    args = parser.parse_args()
    privileges()
    with open(args.config) as handle:
        config = json.load(handle)
    if time.time() * 1000 >= config['deadline_ms']:
        raise ValueError('persistent collector deadline expired')
    if config['scope'] != '.':
        raise ValueError('collector requires the exact Child working directory')
    report = config['report_path']
    # The protected configuration chooses a managed report directory outside
    # full scope. The controller owns its allocation and cleanup plan.
    if os.path.commonpath([os.path.realpath(report), os.path.realpath(config['scope'])]) == os.path.realpath(config['scope']):
        raise ValueError('managed report must be outside workload scope')
    if args.mode == 'collect':
        data, info = collect(config['scope'], config['binding'], config['limits'], config['deadline_ms'])
        fd = os.open(report, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
        try:
            with os.fdopen(fd, 'wb') as handle:
                handle.write(data)
                handle.flush()
                os.fsync(handle.fileno())
        except BaseException:
            os.unlink(report)
            raise
        print(json.dumps(dict(binding=config['binding'], eof=True, **info), separators=(',', ':')))
    else:
        size = config['limits']['max_page_bytes']
        offset = config['offset']
        if not 0 < size <= 262144 or not 0 <= offset <= config['limits']['max_manifest_bytes']:
            raise ValueError('invalid report read budget')
        fd = os.open(report, os.O_RDONLY | os.O_NOFOLLOW)
        try:
            st = os.fstat(fd)
            if not stat.S_ISREG(st.st_mode) or st.st_size > config['limits']['max_manifest_bytes']:
                raise ValueError('invalid managed report')
            data = os.pread(fd, size, offset)
            if not data:
                raise ValueError('empty or out-of-range page')
            while True:
                result = dict(binding=config['binding'], sequence=config['sequence'], offset=offset,
                              encoding='zlib', data_base64=base64.b64encode(zlib.compress(data)).decode(),
                              byte_length=len(data), sha256=digest(data))
                if offset + len(data) == st.st_size:
                    h = hashlib.sha256()
                    position = 0
                    while position < st.st_size:
                        chunk = os.pread(fd, min(65536, st.st_size - position), position)
                        if not chunk:
                            raise ValueError('managed report truncated')
                        h.update(chunk)
                        position += len(chunk)
                    full_hash = 'sha256:' + h.hexdigest()
                    if full_hash != config['report_sha256']:
                        raise ValueError('managed report changed')
                    result['end'] = dict(binding=config['binding'], eof=True,
                                         pages=config['sequence'] + 1, entries=config['report_entries'],
                                         bytes=st.st_size, sha256=full_hash)
                encoded = canonical(result)
                if len(encoded) <= 64000:
                    break
                if len(data) <= 1:
                    raise ValueError('exec output envelope exceeds bound')
                data = data[:len(data) // 2]
            print(encoded.decode())
        finally:
            os.close(fd)


if __name__ == '__main__':
    try:
        main()
    except Exception as error:
        # No partial manifest or workload bytes are projected as successful output.
        import sys
        print(type(error).__name__ + ': collector failed', file=sys.stderr)
        sys.exit(1)
