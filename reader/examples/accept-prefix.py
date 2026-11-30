#!/usr/bin/env python3
"""Accept complete v1 tail frames into a fresh consumer journal and book."""

import argparse
import json
import os
import uuid


def canonical_id(text):
    value = uuid.UUID(text)
    if value.version != 4 or value.variant != uuid.RFC_4122 or str(value) != text:
        raise ValueError("expected a canonical v4 UUID")
    return text


def sequence(text):
    value = int(text)
    if not isinstance(text, str) or not 1 <= value < 2**64 or str(value) != text:
        raise ValueError("expected a positive canonical u64 string")
    return value


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=canonical_id)
    parser.add_argument("offers", help="stdout of a successful finite tail")
    parser.add_argument("limit", nargs="*", metavar="RUN=SEQ",
                        help="optional per-run limits (unlisted runs skipped); otherwise 3 per run")
    args = parser.parse_args()
    limits = {}
    for pair in args.limit:
        run, end = pair.split("=", 1)
        limits[canonical_id(run)] = sequence(end)
    os.umask(0o077)
    last = {}
    with open(args.offers, "rb") as offers, open("accepted.jsonl", "xb") as journal:
        for line in offers:
            if not line.endswith(b"\n"):
                break  # a parseable but unterminated object is not a frame
            frame = json.loads(line)
            advance = frame["advance"]
            if frame["v"] != 1 or advance["source_id"] != args.source:
                raise ValueError("unexpected frame version or source")
            run = canonical_id(advance["capture_id"])
            prev = last.get(run, 0)
            if prev >= (limits.get(run, 0) if limits else 3):
                continue
            seq = sequence(advance["producer_seq"])
            if seq != prev + 1 or (prev == 0 and len(last) == 65536):
                raise ValueError("nonconsecutive or excessive run positions")
            journal.write(line)
            last[run] = seq
        journal.flush()
        os.fsync(journal.fileno())
    if limits and last != limits:
        raise ValueError("offers did not reach all specified acceptance limits")
    with open("accepted.book.new", "x", encoding="ascii") as book:
        book.write(f"tlb1:{args.source}:" + ",".join(f"{run}={last[run]}" for run in sorted(last)))
        book.flush()
        os.fsync(book.fileno())
    os.replace("accepted.book.new", "accepted.book")
    directory = os.open(".", os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(directory)
    finally:
        os.close(directory)


if __name__ == "__main__":
    main()
