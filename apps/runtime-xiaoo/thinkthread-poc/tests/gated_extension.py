#!/usr/bin/python3
"""Transparent SDK framing proxy with an explicitly enabled delivery barrier."""
import json
import os
from pathlib import Path
import struct
import subprocess
import sys
import time


def frame(stream):
    header = stream.read(4)
    if not header:
        return None
    if len(header) != 4:
        raise ValueError('partial SDK frame')
    length = struct.unpack('>I', header)[0]
    if not 0 < length <= 1024 * 1024:
        raise ValueError('invalid SDK frame')
    payload = stream.read(length)
    if len(payload) != length:
        raise ValueError('partial SDK frame')
    return header + payload


if __name__ == '__main__':
    directory = Path(os.environ['POC_BARRIER_DIR'])
    process = subprocess.Popen([os.environ['POC_EXTENSION']], stdin=subprocess.PIPE,
                               stdout=subprocess.PIPE, stderr=sys.stderr)
    try:
        while True:
            request = frame(sys.stdin.buffer)
            if request is None:
                break
            value = json.loads(request[4:])['request']
            process.stdin.write(request)
            process.stdin.flush()
            response = frame(process.stdout)
            if response is None:
                raise ValueError('extension exited')
            if value['method'] == 'deliver' and value['params']['text'].startswith('boundary:'):
                identity = value['params']['messageId']
                (directory / ('entered-' + identity)).write_text(json.dumps({
                    'message_id': identity, 'stage': 'validated_delivery_before_host_actions',
                    'monotonic_ns': time.monotonic_ns()}))
                deadline = time.monotonic() + 20
                while not (directory / ('release-' + identity)).exists():
                    if time.monotonic() >= deadline:
                        raise TimeoutError('delivery barrier not released')
                    time.sleep(.01)
            sys.stdout.buffer.write(response)
            sys.stdout.buffer.flush()
    finally:
        if process.poll() is None:
            process.terminate()
        process.wait(timeout=5)
