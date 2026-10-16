#!/usr/bin/python3
"""Public Agent INT test fixture; ordinary turns use the unchanged real worker."""
import copy
import json
import os
import re
import subprocess
import sys
import threading

bootstrap = sys.stdin.buffer.readline()
snapshot = {'runtime_kind': 'xiaoo', 'schema_version': 1,
            'state': json.loads(bootstrap)['loop_state']}
lock = threading.Lock()
worker = subprocess.Popen([os.environ['POC_REAL_WORKER']], stdin=subprocess.PIPE,
                          stdout=subprocess.PIPE, stderr=sys.stderr)
worker.stdin.write(bootstrap)
worker.stdin.flush()


def emit(value):
    sys.stdout.write(json.dumps(value) + '\n')
    sys.stdout.flush()


def output():
    global snapshot
    for line in worker.stdout:
        response = json.loads(line)
        with lock:
            if response['kind'] == 'state':
                snapshot = response['state']
            emit(response)


thread = threading.Thread(target=output, daemon=True)
thread.start()
try:
    for line in sys.stdin.buffer:
        request = json.loads(line)
        if request.get('kind') == 'submit_turn' and request['text'].startswith('agent-int '):
            target = request['text'].removeprefix('agent-int ')
            if not re.fullmatch(r'tt-[0-9a-f-]{36}', target):
                raise ValueError('invalid owned target')
            result = subprocess.run([os.environ['THINKTHREAD_AGENT_POSIX'], 'kill', '-s', 'INT', target],
                                    capture_output=True, timeout=20)
            with lock:
                emit({'kind': 'event', 'event': {'kind': 'output_delta', 'stream_id': 'assistant',
                      'sequence': 1, 'delta': 'agent_int_exit=' + str(result.returncode)}})
                emit({'kind': 'state', 'state': copy.deepcopy(snapshot)})
                emit({'kind': 'event', 'event': {'kind': 'completed',
                      'outcome': 'complete' if result.returncode == 0 else 'max_turns',
                      'usage': {'input_tokens': 0, 'output_tokens': 0, 'total_tokens': 0}}})
        else:
            worker.stdin.write(line)
            worker.stdin.flush()
finally:
    if worker.poll() is None:
        worker.terminate()
    try:
        worker.wait(timeout=5)
    except subprocess.TimeoutExpired:
        worker.kill()
        worker.wait()
