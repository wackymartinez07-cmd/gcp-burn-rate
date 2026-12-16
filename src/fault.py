import ctypes
import json
import os
import signal
import subprocess
import sys

from sandbox import WORK, check, poll


def child_environment():
    return dict(os.environ, BURN_PARENT_PID=str(os.getpid()))


def protect_child():
    parent = os.environ.get('BURN_PARENT_PID')
    if parent is None:
        return
    libc = ctypes.CDLL(None, use_errno=True)
    if libc.prctl(1, signal.SIGKILL, 0, 0, 0) != 0:
        raise OSError(ctypes.get_errno(), 'could not set parent-death signal')
    check(os.getppid() == int(parent), 'supervisor exited before child startup')


def run(module, *args):
    result = subprocess.run([sys.executable, '-m', module, *map(str, args)],
                            capture_output=True, text=True, timeout=90, env=child_environment())
    if result.stdout:
        print(result.stdout, end='', flush=True)
    check(result.returncode == 0, f'{module} failed: {result.stderr[-1200:]}')
    return [json.loads(line) for line in result.stdout.splitlines() if line.strip()]


def kill_at_barrier(module, barrier, *args):
    path = WORK / barrier
    path.unlink(missing_ok=True)
    process = subprocess.Popen([sys.executable, '-m', module, *map(str, args)],
                               stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                               text=True, env=child_environment())
    try:
        def ready():
            if path.exists():
                return True
            if process.poll() is not None:
                _, error = process.communicate()
                raise RuntimeError(f'{module} exited before fault barrier: {error[-1200:]}')
            return False
        poll(ready, timeout=30, interval=0.05)
        receipt = json.loads(path.read_text())
        process.kill()
        _, error = process.communicate(timeout=10)
        check(process.returncode == -9, f'{module} was not killed: {error[-1200:]}')
        return receipt
    finally:
        if process.poll() is None:
            process.kill()
            process.communicate(timeout=10)
        path.unlink(missing_ok=True)
