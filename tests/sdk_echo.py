"""Exercise standalone Go and Rust modules on the local C broker."""
import argparse
import subprocess
import tempfile
import time
from pathlib import Path


def exercise(build, go, rust):
    processes = []
    config = Path(__file__).resolve().parents[1] / "config/device.json"
    with tempfile.TemporaryDirectory(prefix="xbus-", dir="/tmp") as directory:
        sock = Path(directory) / "bus.sock"

        def start(program, name, *args):
            proc = subprocess.Popen([program, sock, *args])
            processes.append(proc)
            deadline = time.monotonic() + 8
            while proc.poll() is None and time.monotonic() < deadline:
                if sock.exists():
                    reply = subprocess.run([build / "xbus-read", sock, "read", name],
                                           capture_output=True, timeout=4)
                    if reply.returncode == 0:
                        return
                time.sleep(0.05)
            raise RuntimeError(f"{name} failed to register")

        try:
            start(build / "xbus-device", "device", config)
            start(go, "go_echo")
            start(rust, "rust_echo")
            for name in ("go_echo", "rust_echo"):
                for op in ("read.peer", "read.peer.stream", "read.peer.mux"):
                    result = subprocess.check_output([build / "xbus-read", sock, op, name], timeout=6)
                    if result.strip() != b'{"v":1}':
                        raise RuntimeError(f"{name}.{op} returned {result!r}")
                    print(f"{name}.{op} OK")
        finally:
            for proc in reversed(processes):
                proc.terminate()
                try:
                    proc.wait(timeout=4)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for arg in ("build", "go_echo", "rust_echo"):
        parser.add_argument(arg, type=Path)
    args = parser.parse_args()
    exercise(args.build.resolve(), args.go_echo.resolve(), args.rust_echo.resolve())
