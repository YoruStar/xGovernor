#!/usr/bin/python3
"""Deterministic NDJSON worker for public Extension transport tests.

No model calls or tool execution; it does not implement a production worker.
"""
import json
import sys
import time

def emit(value):
    print(json.dumps(value, ensure_ascii=False), flush=True)

bootstrap = json.loads(sys.stdin.readline())
state = bootstrap['loop_state']
emit({'kind': 'ready'})
for line in sys.stdin:
    request = json.loads(line)
    if request['kind'] == 'shutdown':
        break
    if request['kind'] != 'submit_turn':
        continue
    scenario = request['text']
    if scenario == 'idle':
        time.sleep(6)
    text = '界' * 30000 if scenario == 'long_utf8' else 'x' * 65536 if scenario == 'exact_limit' else 'fixture reply'
    emit({'kind': 'event', 'event': {'kind': 'output_delta', 'stream_id': 'assistant', 'sequence': 1, 'delta': text}})
    state['turn_count'] += 1
    emit({'kind': 'state', 'state': {'runtime_kind': 'xiaoo', 'schema_version': 1, 'state': state}})
    if scenario == 'eof':
        break
    event = {'kind': 'completed', 'outcome': 'complete'}
    if scenario != 'missing_usage':
        event['usage'] = {} if scenario == 'empty_usage' else {'input_tokens': 0, 'output_tokens': 0, 'total_tokens': 0}
    terminal = {'kind': 'event', 'event': event}
    if scenario == 'duplicate_batch':
        sys.stdout.write((json.dumps(terminal) + '\n') * 2)
        sys.stdout.flush()
    else:
        emit(terminal)
        if scenario == 'duplicate_delayed':
            time.sleep(.5)
            emit(terminal)
        elif scenario == 'duplicate':
            emit(terminal)
