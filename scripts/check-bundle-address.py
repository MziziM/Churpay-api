#!/usr/bin/env python3
"""Refuse an app bundle that points anywhere but the production API.

Hermes bytecode keeps strings in a table that may be ASCII or UTF-16, so the raw bytes are
searched for both encodings. Prints a verdict line and exits non-zero on a bad bundle.
"""
import sys

PRODUCTION = "https://api.churpay.com/api"
LOCAL_MARKERS = ("http://localhost:4010", "http://10.0.2.2:4010", "http://192.168.", "http://127.0.0.1:4010")


def hits(data: bytes, text: str) -> int:
    return data.count(text.encode()) + data.count(text.encode("utf-16-le"))


def main() -> int:
    if len(sys.argv) < 2:
        print("usage: check-bundle-address.py <bundle>", file=sys.stderr)
        return 2
    data = open(sys.argv[1], "rb").read()
    local = sum(hits(data, marker) for marker in LOCAL_MARKERS)
    prod = hits(data, PRODUCTION)
    print(f"[publish] bundle check: local={local} prod={prod} bytes={len(data)}")
    if local:
        print("[publish] refusing: the bundle contains a local API address", file=sys.stderr)
        return 1
    if not prod:
        print("[publish] refusing: the bundle does not contain the production API address", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
