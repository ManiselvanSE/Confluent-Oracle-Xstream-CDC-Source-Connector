#!/usr/bin/env python3
"""Check a failover-lab marker run for gaps (lost changes) and duplicates (redelivery).

Reads Debezium-style JSON CDC records (one per line) on stdin, keeps the ones whose
after.UNIQUE_SEQ_NUMBER is FO-<run_id>-<seq>, and compares them with 1..expected.

Usage: kafka-console-consumer ... | verify_cdc_sequence.py <run_id> <expected_rows>
Exit code: 0 = no gaps, 1 = gaps found, 2 = bad input/usage.
"""
import json
import sys
from collections import Counter


AVRO_PRIMITIVES = {"null", "boolean", "int", "long", "float", "double", "bytes", "string"}


def unwrap(v):
    """Undo Avro JSON union encoding ({"string": "x"} -> "x", {"ns.Value": {...}} -> {...})."""
    if isinstance(v, dict):
        if len(v) == 1:
            (k, inner), = v.items()
            if k in AVRO_PRIMITIVES or "." in k:
                return unwrap(inner)
        return {k: unwrap(x) for k, x in v.items()}
    return v


def parse(lines, run_id):
    prefix = f"FO-{run_id}-"
    seen = Counter()
    by_instance = Counter()
    first_ts, last_ts = None, None
    for line in lines:
        line = line.strip()
        if not line.startswith("{"):
            continue
        try:
            rec = unwrap(json.loads(line))   # no-op for plain JSON (JSON mode)
        except json.JSONDecodeError:
            continue
        if rec.get("op") not in ("c", "r"):
            continue
        after = rec.get("after") or {}
        key = after.get("UNIQUE_SEQ_NUMBER") or ""
        if not key.startswith(prefix):
            continue
        suffix = key[len(prefix):]
        if not suffix.isdigit():
            continue
        seen[int(suffix)] += 1
        by_instance[after.get("USER_NAME") or "unknown"] += 1
        ts = rec.get("ts_ms")
        if isinstance(ts, int):
            first_ts = ts if first_ts is None else min(first_ts, ts)
            last_ts = ts if last_ts is None else max(last_ts, ts)
    return seen, by_instance, first_ts, last_ts


def ranges(nums):
    """Compress [1,2,3,7,8] -> '1-3, 7-8' so long gaps stay readable."""
    out, start, prev = [], None, None
    for n in sorted(nums):
        if start is None:
            start = prev = n
        elif n == prev + 1:
            prev = n
        else:
            out.append(f"{start}-{prev}" if start != prev else str(start))
            start = prev = n
    if start is not None:
        out.append(f"{start}-{prev}" if start != prev else str(start))
    return ", ".join(out)


def main(argv):
    if len(argv) != 3 or not argv[2].isdigit():
        print(__doc__, file=sys.stderr)
        return 2
    run_id, expected = argv[1], int(argv[2])
    seen, by_instance, first_ts, last_ts = parse(sys.stdin, run_id)

    missing = [n for n in range(1, expected + 1) if n not in seen]
    duplicates = {n: c for n, c in seen.items() if c > 1}
    unexpected = [n for n in seen if n > expected]

    print(f"Run:                 {run_id}")
    print(f"Expected rows:       {expected}")
    print(f"Distinct received:   {len(seen)}")
    print(f"Total records:       {sum(seen.values())}")
    print(f"Missing (gaps):      {len(missing)}" + (f"  -> {ranges(missing)}" if missing else ""))
    print(f"Duplicated rows:     {len(duplicates)}"
          + (f"  ({sum(duplicates.values()) - len(duplicates)} extra deliveries)" if duplicates else ""))
    if unexpected:
        print(f"Beyond expected:     {len(unexpected)} (was the run longer than {expected}?)")
    if by_instance:
        print("Inserted by RAC instance:")
        for inst, n in sorted(by_instance.items()):
            print(f"  {inst:<20} {n}")
    if first_ts and last_ts:
        print(f"Connector emit span: {(last_ts - first_ts) / 1000:.1f}s")

    if missing:
        print("\nRESULT: FAIL - changes are missing. If the load is still running or the connector is"
              " catching up, wait and re-run; otherwise investigate.")
        return 1
    print("\nRESULT: PASS - no data loss."
          + (" Duplicates are expected with at-least-once delivery after a failover/restart;"
             " make consumers idempotent (see downstream/README.md)." if duplicates else ""))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
