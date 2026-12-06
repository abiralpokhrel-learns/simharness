"""One-command manager for the optional live Kafka + Postgres integration tests.

Usage (from the repo root, with the project venv activated)::

    python scripts/live.py up        # start Kafka (WSL) + Postgres (pgserver)
    python scripts/live.py status    # what's running, and the env vars to copy
    python scripts/live.py test      # run both live integration tests
    python scripts/live.py suite     # run the full suite with both systems live
    python scripts/live.py down      # stop both, cleanly

On Windows, Kafka runs in the WSL2 Ubuntu distro (``SIMHARNESS_WSL_DISTRO``,
default ``Ubuntu-24.04``), advertised on the WSL IP so the Windows client can
reach it — localhost forwarding is never assumed. On Linux it runs locally on
127.0.0.1. Either way the broker tarball is auto-downloaded on first use when
``$HOME/kafka_2.13-3.9.1`` is absent (a JDK is the only prerequisite).
Postgres runs via ``pgserver`` (in the ``dev`` extra) with data in ``pgdata/``,
held by a small background holder process so the server survives this script.

State (pid files, logs, the Postgres URI) lives in ``.live/`` (gitignored).
Everything is idempotent: re-running ``up`` reuses healthy processes, and
``down`` cleans up holders, pid files, and any orphaned postmaster.
"""

from __future__ import annotations

import argparse
import contextlib
import json
import os
import socket
import subprocess
import sys
import time
from pathlib import Path
from urllib.parse import urlparse

ROOT = Path(__file__).resolve().parent.parent
STATE = ROOT / ".live"
PGDATA = ROOT / "pgdata"
DISTRO = os.environ.get("SIMHARNESS_WSL_DISTRO", "Ubuntu-24.04")
IS_WINDOWS = os.name == "nt"
DETACHED = subprocess.CREATE_NEW_PROCESS_GROUP if IS_WINDOWS else 0


def log(message: str) -> None:
    print(message, flush=True)


def tcp_ok(host: str, port: int, timeout: float = 3.0) -> bool:
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        return False


def pid_alive(pid: int) -> bool:
    if pid <= 0:
        return False
    if IS_WINDOWS:
        result = subprocess.run(
            ["tasklist", "/FI", f"PID eq {pid}", "/FO", "CSV", "/NH"],
            capture_output=True,
            text=True,
            timeout=15,
        )
        return f'"{pid}"' in result.stdout
    try:
        os.kill(pid, 0)
    except OSError:
        return False
    return True


def kill_pid(pid: int) -> None:
    if pid <= 0 or not pid_alive(pid):
        return
    if IS_WINDOWS:
        subprocess.run(
            ["taskkill", "/PID", str(pid), "/T", "/F"],
            capture_output=True,
            timeout=30,
        )
    else:
        with contextlib.suppress(OSError):
            os.kill(pid, 15)


def read_json(path: Path) -> dict[str, object]:
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}
    return data if isinstance(data, dict) else {}


def write_json(path: Path, data: dict[str, object]) -> None:
    path.write_text(json.dumps(data), encoding="utf-8")


def tail_text(path: Path, lines: int = 25) -> str:
    try:
        content = path.read_bytes()[-65536:].decode("utf-8", errors="replace")
    except OSError:
        return "(no log)"
    return "\n".join(content.splitlines()[-lines:])


# --- Kafka (in WSL) -------------------------------------------------------


def wsl_ip() -> str:
    result = subprocess.run(
        ["wsl", "-d", DISTRO, "hostname", "-I"],
        capture_output=True,
        text=True,
        timeout=60,
    )
    tokens = result.stdout.split()
    if result.returncode != 0 or not tokens:
        raise SystemExit(
            f"cannot get WSL IP from distro {DISTRO!r}; "
            "check `wsl --list --verbose` and SIMHARNESS_WSL_DISTRO"
        )
    return tokens[0]


def win_to_wsl(path: Path) -> str:
    resolved = path.resolve()
    drive = resolved.drive.rstrip(":").lower()
    rest = resolved.as_posix()[len(resolved.drive) :]
    return f"/mnt/{drive}{rest}"


def kafka_reusable(ip: str) -> bool:
    info = read_json(STATE / "kafka.json")
    pid = info.get("pid")
    return (
        info.get("ip") == ip
        and isinstance(pid, int)
        and pid_alive(pid)
        and tcp_ok(ip, 9092)
    )


def kafka_ip() -> str:
    """Advertised broker address it: the WSL IP on Windows, localhost elsewhere."""
    return wsl_ip() if IS_WINDOWS else "127.0.0.1"


def start_kafka(ip: str) -> None:
    STATE.mkdir(exist_ok=True)
    log_path = STATE / "kafka.out"
    if IS_WINDOWS:
        script = win_to_wsl(ROOT / "scripts" / "kafka-in-wsl.sh")
        log(f"kafka: starting broker in WSL distro {DISTRO} (advertised {ip}:9092) ...")
        cmd = ["wsl", "-d", DISTRO, "bash", script, ip]
        popen_kwargs: dict[str, object] = {"creationflags": DETACHED}
    else:
        script = str(ROOT / "scripts" / "kafka-in-wsl.sh")
        log(f"kafka: starting local broker (advertised {ip}:9092) ...")
        kafka_home = os.environ.get("SIMHARNESS_KAFKA_HOME", "")
        env = {**os.environ, "KAFKA_HOME": kafka_home} if kafka_home else None
        cmd = ["bash", script, ip]
        popen_kwargs = {"env": env, "start_new_session": True}
    with log_path.open("ab") as handle:
        proc = subprocess.Popen(
            cmd,
            stdout=handle,
            stderr=subprocess.STDOUT,
            stdin=subprocess.DEVNULL,
            **popen_kwargs,
        )
    write_json(STATE / "kafka.json", {"pid": proc.pid, "ip": ip})
    deadline = time.monotonic() + 180
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            rc = proc.poll()
            raise SystemExit(f"kafka: broker exited early (rc={rc}):\n{tail_text(log_path)}")
        started = "Kafka Server started" in tail_text(log_path, lines=400)
        if started and tcp_ok(ip, 9092):
            log("kafka: up")
            return
        time.sleep(2)
    kill_pid(proc.pid)
    raise SystemExit(f"kafka: no 'Kafka Server started' after 180s:\n{tail_text(log_path)}")


def stop_kafka() -> None:
    info = read_json(STATE / "kafka.json")
    pid = info.get("pid")
    if isinstance(pid, int):
        kill_pid(pid)
    # Belt and braces: kill any broker left behind regardless of holder.
    if IS_WINDOWS:
        subprocess.run(
            ["wsl", "-d", DISTRO, "pkill", "-TERM", "-f", "kafka.Kafka"],
            capture_output=True,
            timeout=60,
        )
    else:
        with contextlib.suppress(OSError), contextlib.suppress(subprocess.TimeoutExpired):
            subprocess.run(
                ["pkill", "-TERM", "-f", "kafka.Kafka"], capture_output=True, timeout=60
            )
    host = info.get("ip")
    if not isinstance(host, str):
        with contextlib.suppress(Exception):
            host = kafka_ip()
    if isinstance(host, str):
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline and tcp_ok(host, 9092):
            time.sleep(0.5)
    (STATE / "kafka.json").unlink(missing_ok=True)
    log("kafka: stopped")


def ensure_kafka(ip: str) -> None:
    if kafka_reusable(ip):
        log("kafka: already up, reusing")
        return
    start_kafka(ip)


# --- Postgres (pgserver) ---------------------------------------------------


def pg_uri_path() -> Path:
    return STATE / "pg_uri.txt"


def pg_ok(uri: str) -> bool:
    parsed = urlparse(uri)
    if parsed.hostname and parsed.port and not tcp_ok(parsed.hostname, parsed.port):
        return False
    try:
        import psycopg  # optional: a bare TCP connect already proves listening
    except ImportError:
        # No psycopg: fall back to the Unix socket file pgserver uses on POSIX.
        from urllib.parse import parse_qs

        hosts = parse_qs(parsed.query).get("host", [])
        return bool(hosts) and any(Path(hosts[0]).glob(".s.PGSQL.*"))
    try:
        with psycopg.connect(uri, connect_timeout=3) as conn:
            conn.execute("SELECT 1").fetchone()
    except Exception:  # liveness probe: any failure means not ready
        return False
    return True


def pg_ctl_path() -> Path:
    import pgserver

    bundled = Path(pgserver.__file__).resolve().parent / "pginstall" / "bin"
    return bundled / ("pg_ctl.exe" if IS_WINDOWS else "pg_ctl")


def stop_pg_cluster() -> None:
    try:
        ctl = pg_ctl_path()
    except Exception:  # pgserver may not be installed
        return
    subprocess.run(
        [str(ctl), "-D", str(PGDATA), "stop", "-m", "fast", "-t", "60"],
        capture_output=True,
        timeout=90,
    )


def pg_holder() -> int:
    """Hidden subcommand: own the pgserver instance until asked to stop."""
    import pgserver

    STATE.mkdir(exist_ok=True)
    server = None
    for attempt in (1, 2):
        try:
            server = pgserver.get_server(str(PGDATA))
            break
        except Exception:  # retry once after a clean stop below
            if attempt == 2:
                raise
            # A previous holder may have left a hung/orphaned postmaster whose
            # recovery outlives pg_ctl's short timeout; stop it and retry.
            stop_pg_cluster()
            time.sleep(2)
    assert server is not None
    pg_uri_path().write_text(server.get_uri(), encoding="utf-8")
    print(server.get_uri(), flush=True)
    stop_file = STATE / "pg_stop"
    while not stop_file.exists():
        time.sleep(0.5)
    return 0


def start_pg() -> str:
    STATE.mkdir(exist_ok=True)
    uri_path = pg_uri_path()
    if uri_path.exists():
        uri = uri_path.read_text(encoding="utf-8").strip()
        if uri and pg_ok(uri):
            log("postgres: already up, reusing")
            return uri
        uri_path.unlink(missing_ok=True)
    (STATE / "pg_stop").unlink(missing_ok=True)
    log_path = STATE / "pg.out"
    log("postgres: starting pgserver ...")
    with log_path.open("ab") as handle:
        proc = subprocess.Popen(
            [sys.executable, str(Path(__file__).resolve()), "pg-holder"],
            stdout=handle,
            stderr=subprocess.STDOUT,
            stdin=subprocess.DEVNULL,
            creationflags=DETACHED,
            start_new_session=not IS_WINDOWS,
        )
    write_json(STATE / "pg.json", {"pid": proc.pid})
    deadline = time.monotonic() + 120
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            rc = proc.poll()
            raise SystemExit(
                f"postgres: holder exited early (rc={rc}):\n{tail_text(log_path)}"
            )
        if uri_path.exists():
            uri = uri_path.read_text(encoding="utf-8").strip()
            if uri and pg_ok(uri):
                log("postgres: up")
                return uri
        time.sleep(1)
    kill_pid(proc.pid)
    raise SystemExit(f"postgres: not accepting connections after 120s:\n{tail_text(log_path)}")


def stop_pg() -> None:
    (STATE / "pg_stop").touch()
    info = read_json(STATE / "pg.json")
    pid = info.get("pid")
    if isinstance(pid, int):
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline and pid_alive(pid):
            time.sleep(0.5)
        kill_pid(pid)
    stop_pg_cluster()
    for name in ("pg_stop", "pg_uri.txt", "pg.json"):
        (STATE / name).unlink(missing_ok=True)
    log("postgres: stopped")


# --- Commands ---------------------------------------------------------------


def ensure_up() -> tuple[str, str]:
    STATE.mkdir(exist_ok=True)
    ip = kafka_ip()
    ensure_kafka(ip)
    uri = start_pg()
    return ip, uri


def print_env(ip: str, uri: str) -> None:
    print("\nFor your own shell/session, set:")
    if IS_WINDOWS:
        print(f'  $env:SIMHARNESS_KAFKA_BROKERS = "{ip}:9092"        # PowerShell')
        print(f'  $env:SIMHARNESS_POSTGRES_DSN = "{uri}"')
    else:
        print(f'  export SIMHARNESS_KAFKA_BROKERS="{ip}:9092"')
        print(f'  export SIMHARNESS_POSTGRES_DSN="{uri}"')


def cmd_up() -> int:
    brokers, uri = ensure_up()
    print_env(brokers, uri)
    return 0


def cmd_down() -> int:
    STATE.mkdir(exist_ok=True)
    try:
        stop_pg()
    finally:
        with contextlib.suppress(Exception):  # down should try everything
            stop_kafka()
    return 0


def cmd_status() -> int:
    try:
        ip = kafka_ip()
        kafka_state = "up" if tcp_ok(ip, 9092) else "down"
        where = DISTRO if IS_WINDOWS else "local"
        print(f"kafka:    {kafka_state}  (brokers {ip}:9092, {where})")
    except SystemExit as exc:
        print(f"kafka:    unknown ({exc})")
        ip = ""
    uri = ""
    if pg_uri_path().exists():
        uri = pg_uri_path().read_text(encoding="utf-8").strip()
    print(f"postgres: {'up' if uri and pg_ok(uri) else 'down'}  ({uri or 'no uri recorded'})")
    if ip and uri:
        print_env(ip, uri)
    return 0


def run_pytest(args: list[str]) -> int:
    brokers, uri = ensure_up()
    env = {**os.environ, "SIMHARNESS_KAFKA_BROKERS": f"{brokers}:9092",
           "SIMHARNESS_POSTGRES_DSN": uri}
    result = subprocess.run([sys.executable, "-m", "pytest", *args], env=env)
    return result.returncode


def cmd_test() -> int:
    tests = ["tests/test_kafka_integration.py", "tests/test_postgres_integration.py"]
    return run_pytest([*tests, "-v"])


def cmd_suite() -> int:
    return run_pytest(["-q"])


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = parser.add_subparsers(dest="command", required=True)
    for name, help_text in [
        ("up", "start Kafka and Postgres (pgserver)"),
        ("down", "stop both, cleanly"),
        ("status", "show what is running and the env vars to copy"),
        ("test", "start both if needed, run the two live integration tests"),
        ("suite", "start both if needed, run the full test suite (-q)"),
    ]:
        sub.add_parser(name, help=help_text)
    sub.add_parser("pg-holder", help="internal: hold the pgserver instance")
    args = parser.parse_args(argv)
    if args.command == "pg-holder":
        return pg_holder()
    return {
        "up": cmd_up,
        "down": cmd_down,
        "status": cmd_status,
        "test": cmd_test,
        "suite": cmd_suite,
    }[args.command]()


if __name__ == "__main__":
    raise SystemExit(main())
