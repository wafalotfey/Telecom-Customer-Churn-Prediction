"""Supervise the same local Airflow components without logging admin passwords."""
import signal
import subprocess
import time


def main():
    processes = []
    stopping = False

    def stop(_signum=None, _frame=None):
        nonlocal stopping
        stopping = True

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    failed = False
    try:
        for component in ("scheduler", "webserver", "triggerer"):
            processes.append(subprocess.Popen(["airflow", component]))
        while not stopping:
            if any(p.poll() is not None for p in processes):
                failed = True
                break
            time.sleep(1)
    finally:
        for process in processes:
            if process.poll() is None:
                process.terminate()
        deadline = time.monotonic() + 45
        for process in processes:
            try:
                process.wait(timeout=max(0.1, deadline - time.monotonic()))
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
    if failed:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
