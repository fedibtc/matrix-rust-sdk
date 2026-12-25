#!/usr/bin/env python3
"""Merge-queue CI entrypoint for fedibtc/matrix-rust-sdk.

Runs inside a pinned Nix toolchain shell (stdlib-only Python 3) so trusted-ci
workers have a reproducible Rust >= 1.96 toolchain plus C/CMake build tools for
bundled-sqlite and aws-lc-sys.
"""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
NIXPKGS_PIN = "github:NixOS/nixpkgs/c555305170f8bdcc9d420912c04cdf3d6d61d08c"
NIX_PACKAGES = (
    f"{NIXPKGS_PIN}#rustc",
    f"{NIXPKGS_PIN}#cargo",
    f"{NIXPKGS_PIN}#cargo-nextest",
    f"{NIXPKGS_PIN}#gcc",
    f"{NIXPKGS_PIN}#cmake",
    f"{NIXPKGS_PIN}#pkg-config",
    f"{NIXPKGS_PIN}#perl",
)


def run_step(label: str, cmd: list[str], env: dict[str, str]) -> None:
    t0 = time.monotonic()
    print(f"==> [{label}] {' '.join(cmd)}", flush=True)
    res = subprocess.run(cmd, cwd=ROOT, env=env)
    elapsed = time.monotonic() - t0
    if res.returncode != 0:
        print(f"[FAIL] {label} (exit {res.returncode}, {elapsed:.1f}s)", flush=True)
        sys.exit(res.returncode)
    print(f"[PASS] {label} ({elapsed:.1f}s)", flush=True)


def main() -> int:
    if os.environ.get("MERGEQ_CI_IN_NIX_SHELL") != "1":
        nix = shutil.which("nix")
        if nix is None:
            print("error: `nix` not found in PATH", file=sys.stderr)
            return 127
        env = os.environ.copy()
        env["MERGEQ_CI_IN_NIX_SHELL"] = "1"
        cmd = [
            nix,
            "--extra-experimental-features",
            "nix-command flakes",
            "shell",
            *NIX_PACKAGES,
            "--command",
            sys.executable,
            str(Path(__file__).resolve()),
            *sys.argv[1:],
        ]
        return subprocess.run(cmd, cwd=ROOT, env=env).returncode

    env = os.environ.copy()
    env.setdefault("CARGO_TERM_COLOR", "never")
    env.setdefault("PAGER", "cat")

    t_start = time.monotonic()
    run_step("rustc-version", ["rustc", "--version"], env)
    # Every crate under crates/, whose directories are named after their packages.
    # The integration tests that need a homeserver are in testing/.
    crates = sorted(path.parent.name for path in ROOT.glob("crates/*/Cargo.toml"))
    packages = [arg for crate in crates for arg in ("-p", crate)]
    # Fedi's app turns on the two experimental features.
    features = "testing,bundled-sqlite,experimental-push-secrets,experimental-widgets"
    nextest = ["cargo", "nextest", "run", "--locked", *packages, "--features", features]
    run_step("build-unit-tests", [*nextest, "--no-run"], env)
    run_step("unit-tests", [*nextest, "--no-fail-fast"], env)
    print(f"==> All matrix-rust-sdk CI steps passed in {time.monotonic() - t_start:.1f}s", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
