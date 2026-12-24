"""Loopback RaftKV client. Preserve the same identity and sequence across retries."""
import argparse
import socket
import struct
import time


def encode(client, sequence, operation, *fields):
    tag = ("get", "put", "delete", "cas").index(operation)
    if len(fields) != (1, 2, 1, 3)[tag] or fields[0] is None:
        raise ValueError("expected key, key value, key, or key expected replacement")
    data = bytearray(struct.pack("<4sQQB", b"KV01", client, sequence, tag))
    for field in fields:
        if field is None:
            data.append(0)
        else:
            raw = field.encode()
            data.extend(struct.pack("<BQ", 1, len(raw)))
            data.extend(raw)
    if len(data) > 262144:
        raise ValueError("request exceeds 256 KiB")
    return struct.pack(">4sI", b"RKC1", len(data)) + data


def request(ports, data, timeout=20):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        for port in ports:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            try:
                with socket.create_connection(("127.0.0.1", port), min(remaining, 1)) as sock:
                    sock.settimeout(min(remaining, 5))
                    sock.sendall(data)
                    with sock.makefile("rb") as stream:
                        header = stream.read(4)
                        if len(header) != 4:
                            continue
                        size, = struct.unpack(">I", header)
                        if not 1 <= size <= 1048582:
                            raise ValueError("invalid response length")
                        response = stream.read(size)
                        if len(response) == size and response != b"RETRY":
                            return response.decode()
            except OSError:
                continue
        time.sleep(0.05)
    raise TimeoutError("outcome unknown; retry with the same request")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("ports", help="comma-separated loopback ports")
    parser.add_argument("client", type=int)
    parser.add_argument("sequence", type=int)
    parser.add_argument("operation", choices=["get", "put", "delete", "cas"])
    parser.add_argument("fields", nargs="+", help="For CAS use - for absent expected or replacement")
    args = parser.parse_args()
    if args.operation == "cas":
        args.fields[1:] = [None if f == "-" else f for f in args.fields[1:]]
    print(request([int(p) for p in args.ports.split(",")],
                  encode(args.client, args.sequence, args.operation, *args.fields)))
