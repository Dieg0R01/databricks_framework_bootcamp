#!/usr/bin/env python3
"""Generate synthetic person JSONL files with Faker."""

from __future__ import annotations

import argparse
import json
import random
import sys
from pathlib import Path

from faker import Faker

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))


def generate_records(records: int, seed: int) -> list[dict]:
    faker = Faker()
    Faker.seed(seed)
    random.seed(seed)

    offices = ["RIO", "MAD", "BCN", ""]
    output: list[dict] = []
    for index in range(records):
        office = random.choice(offices)
        age = None if index % 17 == 0 else random.randint(18, 65)
        record = {
            "name": faker.name(),
            "office": office,
        }
        if age is not None:
            record["age"] = age
        output.append(record)
    return output


def main() -> int:
    parser = argparse.ArgumentParser(description="Generate Faker person JSONL")
    parser.add_argument("--records", type=int, required=True)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument(
        "--output",
        default=None,
        help="Output path (default: data/input/benchmark/person_{n}.jsonl)",
    )
    args = parser.parse_args()

    output_path = Path(args.output) if args.output else (
        PROJECT_ROOT / "data" / "input" / "benchmark" / f"person_{args.records}.jsonl"
    )
    output_path.parent.mkdir(parents=True, exist_ok=True)

    records = generate_records(args.records, args.seed)
    with output_path.open("w", encoding="utf-8") as handle:
        for record in records:
            handle.write(json.dumps(record, ensure_ascii=False) + "\n")

    print(f"Generated {len(records)} records at {output_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
