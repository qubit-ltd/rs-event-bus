#!/usr/bin/env python3
"""Check public crate usage through consumer fixtures maintained in this repository."""

import subprocess
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
FIXTURES = (
    "tests/fixtures/documentation_consumer/Cargo.toml",
    "tests/fixtures/discovery_consumer/Cargo.toml",
    "tests/fixtures/discovery_provider/Cargo.toml",
)


def main() -> int:
    for manifest in FIXTURES:
        command = [
            "cargo", "test", "--locked", "--manifest-path", str(ROOT / manifest),
        ]
        print(f"[consumer fixture] $ {' '.join(command)}", flush=True)
        result = subprocess.run(command, cwd=ROOT, check=False)
        if result.returncode:
            return result.returncode
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
