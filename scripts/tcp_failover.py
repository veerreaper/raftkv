"""Run five real node processes, kill the elected leader, verify a replacement.

Requires `cargo build --release` and Python 3.10+. Uses only loopback and temporary data.
Check successive write results and a final replicated read through leader loss.
"""
import argparse
import json
import os
from pathlib import Path
import re
import socket
import subprocess
import tempfile
import time
from client import encode, request
from concurrent.futures import ThreadPoolExecutor


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", default="target/release/raftkv.exe" if os.name == "nt" else "target/release/raftkv")
    args = parser.parse_args()
    binary = str(Path(args.binary).resolve())
    reservations = [socket.socket() for _ in range(5)]
    for sock in reservations:
        sock.bind(("127.0.0.1", 0))
    peers = [f"{i}=127.0.0.1:{sock.getsockname()[1]}" for i, sock in enumerate(reservations)]
    processes, streams = [], []
    with tempfile.TemporaryDirectory(prefix="raftkv-tcp-") as directory:
        root = Path(directory)
        try:
            for sock in reservations:
                sock.close()
            for i in range(5):
                output = (root / f"{i}.log").open("wb")
                streams.append(output)
                processes.append(subprocess.Popen(
                    [binary, "serve", str(i), str(root / f"{i}.journal"), *peers],
                    stdout=output, stderr=subprocess.STDOUT,
                    creationflags=subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0,
                ))

            def elected(excluded=None):
                deadline = time.monotonic() + 20
                stable_since = None
                last = None
                while time.monotonic() < deadline:
                    leaders = []
                    for i, process in enumerate(processes):
                        if i == excluded:
                            continue
                        if process.poll() is not None:
                            raise RuntimeError(f"node {i} exited: {(root / f'{i}.log').read_text()}")
                        events = re.findall(r"node=(\d+) term=(\d+) role=(\w+)", (root / f"{i}.log").read_text())
                        if events and events[-1][2] == "Leader":
                            leaders.append((i, int(events[-1][1])))
                    candidate = leaders[0] if len(leaders) == 1 else None
                    if candidate is not None and candidate == last:
                        if time.monotonic() - stable_since >= 1:
                            return candidate
                    else:
                        stable_since = time.monotonic()
                        last = candidate
                    time.sleep(0.05)
                raise RuntimeError("no stable leader within 20 seconds")

            before = elected()
            ports = [int(peer.rsplit(":", 1)[1]) for peer in peers]
            def write(sequence):
                result = request(ports, encode(7, sequence, "put", "counter", str(sequence)))
                expected = "ABSENT" if sequence == 1 else f"VALUE {sequence-1}"
                if result != expected:
                    raise AssertionError((sequence, result, expected))

            for sequence in range(1, 4):
                write(sequence)
            with ThreadPoolExecutor(max_workers=1) as pool:
                writer = pool.submit(lambda: [write(i) for i in range(4, 11)])
                time.sleep(0.08)
                processes[before[0]].kill()
                processes[before[0]].wait(timeout=5)
                writer.result()
            assert request(ports, encode(7, 11, "get", "counter")) == "VALUE 10"
            cas = encode(7, 12, "cas", "counter", "10", "11")
            assert request(ports, cas) == request(ports, cas) == "SWAPPED"
            assert request(ports, encode(7, 13, "delete", "counter")) == "VALUE 11"
            assert request(ports, encode(7, 14, "get", "counter")) == "ABSENT"
            after = elected(excluded=before[0])
            assert before[0] != after[0] and after[1] > before[1]
            print(json.dumps({"nodes": 5, "writes": 10, "initial_leader": before[0], "initial_term": before[1],
                              "replacement_leader": after[0], "replacement_term": after[1], "result": "passed"}))
        except Exception:
            for i in range(len(processes)):
                print(f"node {i}:\n{(root / f'{i}.log').read_text()}")
            raise
        finally:
            for process in processes:
                if process.poll() is None:
                    process.kill()
                process.wait(timeout=5)
            for stream in streams:
                stream.close()
            for sock in reservations:
                sock.close()


if __name__ == "__main__":
    main()
