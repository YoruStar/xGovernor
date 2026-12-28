"""Forward command output and emit a receipt from its owning supervisor."""
import json
import os
import signal
import sys

stop_requested = False


def cancel(_signal, _frame):
    global stop_requested
    stop_requested = True


def main():
    prefix = bytes.fromhex(sys.argv[1])
    timeout_ms, grace_ms = map(int, sys.argv[2:4])
    cwd, count = sys.argv[4:6]
    env = os.environ.copy()
    tag = prefix.decode().split(":")[-1].strip("\0")
    packed = b"".join(os.fsencode(env.pop(f"{tag}-{i}")) for i in range(int(count)))

    def fields():
        pos = 0
        while pos < len(packed):
            start = packed.index(b":", pos) + 1
            pos = start + int(packed[pos:start - 1])
            yield os.fsdecode(packed[start:pos])

    pairs = fields()
    env.update(zip(pairs, pairs))
    signal.signal(signal.SIGTERM, cancel)
    adopt_descendants()
    sys.stdout.buffer.write(prefix)
    sys.stdout.buffer.flush()
    sizes = {"stdout": 0, "stderr": 0}

    def output(name, data):
        stream = getattr(sys, name).buffer
        stream.write(data)
        stream.flush()
        sizes[name] += len(data)

    # run_command stops polling once it observes foreground exit. A signal
    # received while reaping descendants cannot change the foreground result.
    stopped = False

    def cancelled():
        nonlocal stopped
        stopped = stop_requested
        return stopped

    code, timed_out = run_command(
        sys.argv[6:], cwd or None, env, timeout_ms, grace_ms, cancelled, output,
        stop_on_exit=True,
    )
    # A concurrent stop can arrive while Python restores signal handlers
    # during shutdown. Cleanup is complete, so protect the receipt and End.
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
    receipt = json.dumps([code, timed_out, sizes["stdout"], sizes["stderr"], stopped]).encode()
    sys.stdout.buffer.write(b"\x01" + prefix[1:] + receipt + b"\0")
    sys.stdout.buffer.flush()


if __name__ == "__main__":
    main()
