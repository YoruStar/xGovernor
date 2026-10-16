#!/usr/bin/python3
"""No-model worker with observable execution and bounded owner-released barriers."""
import json
import os
from pathlib import Path
import sys
import time


def emit(value):
    print(json.dumps(value), flush=True)


bootstrap = json.loads(sys.stdin.readline())
state = bootstrap['loop_state']
directory = Path(os.environ['POC_BARRIER_DIR'])
emit({'kind': 'ready'})
for line in sys.stdin:
    request = json.loads(line)
    if request['kind'] != 'submit_turn':
        continue
    identity = request['turn_id']
    text = request['text']
    (directory / ('executed-' + identity)).write_text(json.dumps({
        'message_id': identity, 'model_calls': 0, 'tool_calls': 0,
        'policy': request['ext']['xiaoo'], 'worker_pid': os.getpid(),
        'monotonic_ns': time.monotonic_ns()}))
    if text.startswith(('gate:', 'boundary:')):
        deadline = time.monotonic() + 30
        while not (directory / ('finish-' + identity)).exists():
            if time.monotonic() >= deadline:
                raise TimeoutError('execution barrier not released')
            time.sleep(.01)
    state['turn_count'] += 1
    emit({'kind': 'state', 'state': {'runtime_kind': 'xiaoo', 'schema_version': 1, 'state': state}})
    if text == 'eof':
        break
    event = {'kind': 'completed', 'outcome': 'complete'}
    if text != 'invalid-terminal':
        event['usage'] = {'input_tokens': 0, 'output_tokens': 0, 'total_tokens': 0}
    terminal = {'kind': 'event', 'event': event}
    emit(terminal)
    if text == 'late-terminal':
        time.sleep(.3)
        emit(terminal)
