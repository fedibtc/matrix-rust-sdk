#!/usr/bin/env python3
"""Merge-queue CI entrypoint for fedibtc/matrix-rust-sdk.

Runs inside a pinned Nix toolchain shell (stdlib-only Python 3) so trusted-ci
workers have a reproducible Rust >= 1.96 toolchain plus C/CMake build tools for
bundled-sqlite and aws-lc-sys.
"""

from __future__ import annotations

import os
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import urllib.request
from collections.abc import Iterator
from contextlib import contextmanager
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
    # 1.117.0, the version that the tests are known to pass with.
    "github:NixOS/nixpkgs/807e9154dcb16384b1b765ebe9cd2bba2ac287fd#matrix-synapse",
)

# The port is set in synapse.yaml.
HOMESERVER_URL = "http://127.0.0.1:8228"


def run_step(label: str, cmd: list[str], env: dict[str, str]) -> None:
    t0 = time.monotonic()
    print(f"==> [{label}] {' '.join(cmd)}", flush=True)
    res = subprocess.run(cmd, cwd=ROOT, env=env)
    elapsed = time.monotonic() - t0
    if res.returncode != 0:
        print(f"[FAIL] {label} (exit {res.returncode}, {elapsed:.1f}s)", flush=True)
        sys.exit(res.returncode)
    print(f"[PASS] {label} ({elapsed:.1f}s)", flush=True)


@contextmanager
def synapse(env: dict[str, str]) -> Iterator[None]:
    """Run the homeserver that the integration tests talk to."""
    # Fail if another server has the port, or the tests would talk to that one.
    with socket.socket() as probe:
        probe.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        probe.bind(("127.0.0.1", 8228))
    with tempfile.TemporaryDirectory() as data:
        config = f"{data}/homeserver.yaml"
        generate = ["--server-name", "matrix-sdk.rs", "--report-stats", "no", "--generate-config"]
        # The generated config has it write its log to this working directory.
        subprocess.run(["synapse_homeserver", "-c", config, *generate], cwd=data, env=env, check=True)
        extra = ROOT / ".config/mergeq/synapse.yaml"
        log = Path(data, "output.log")
        with log.open("wb") as output:
            server = subprocess.Popen(
                ["synapse_homeserver", "-c", config, "-c", str(extra)],
                cwd=data,
                env=env,
                stdout=output,
                stderr=subprocess.STDOUT,
            )
        try:
            wait_until_up(server, log)
            yield
        finally:
            server.terminate()
            server.wait()


def wait_until_up(server: subprocess.Popen[bytes], log: Path) -> None:
    deadline = time.monotonic() + 60
    while server.poll() is None and time.monotonic() < deadline:
        try:
            urllib.request.urlopen(f"{HOMESERVER_URL}/_matrix/client/versions", timeout=5)
            return
        except OSError:
            time.sleep(0.5)
    print(log.read_text(errors="replace"), flush=True)
    sys.exit("[FAIL] Synapse did not start")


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
    # Compiled into the integration tests.
    env["HOMESERVER_URL"] = HOMESERVER_URL

    t_start = time.monotonic()
    run_step("rustc-version", ["rustc", "--version"], env)
    # The crates and features that Fedi's web app uses.
    web = ["e2e-encryption", "experimental-push-secrets", "experimental-widgets", "indexeddb", "js"]
    run_step(
        "check-wasm",
        [
            *("cargo", "check", "--locked", "--target", "wasm32-unknown-unknown"),
            *("-p", "matrix-sdk", "-p", "matrix-sdk-ui", "--no-default-features"),
            *("--features", ",".join(f"matrix-sdk/{feature}" for feature in web)),
        ],
        env,
    )
    # Every crate under crates/, whose directories are named after their packages.
    crates = sorted(path.parent.name for path in ROOT.glob("crates/*/Cargo.toml"))
    packages = [arg for name in (*crates, "matrix-sdk-integration-testing") for arg in ("-p", name)]
    # Fedi's app turns on the two experimental features.
    features = "testing,bundled-sqlite,experimental-push-secrets,experimental-widgets"
    nextest = ["cargo", "nextest", "run", "--locked", *packages, "--features", features]
    run_step("build-tests", [*nextest, "--no-run"], env)
    needs_server = "package(matrix-sdk-integration-testing)"
    run_step("unit-tests", [*nextest, "--no-fail-fast", "-E", f"not {needs_server}"], env)
    with synapse(env):
        # Some of these tests expect an answer within a second or two.
        few = ["--test-threads", "8"]
        run_step("integration-tests", [*nextest, "--no-fail-fast", *few, "-E", needs_server], env)
    print(f"==> All matrix-rust-sdk CI steps passed in {time.monotonic() - t_start:.1f}s", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
