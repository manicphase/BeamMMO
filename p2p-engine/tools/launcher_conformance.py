#!/usr/bin/env python3
"""Optional end-to-end conformance check against the *real* BeamMP Launcher.

The Rust test suite uses a launcher mock. This script additionally drives a
real, locally built BeamMP-Launcher (v2.3+) to prove the agent speaks the actual
launcher protocol: TCP handshake, version check, key, `SR`/`Done` resource sync,
64-byte `U` magic, `M` map, UDP magic binding, `H` sync and server packets
(`P0`, `Sn`, `Ss`, `Sp`, the `M` level, the `t` time-sync reply and the `Os`
echo) forwarded to a fake game.

Usage:
    cargo build --release
    BEAMMP_LAUNCHER=/path/to/BeamMP-Launcher \
        python3 tools/launcher_conformance.py

Optional env vars:
    BEAMMP_AGENT   path to beam-p2p-agent (default: target/release/beam-p2p-agent)
    LAUNCHER_PORT  launcher core port (default: 4550; the game proxy is +1)
"""

import os
import socket
import struct
import subprocess
import sys
import time
import zlib

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
AGENT = os.environ.get(
    "BEAMMP_AGENT", os.path.join(ROOT, "target", "release", "beam-p2p-agent")
)
LAUNCHER = os.environ.get("BEAMMP_LAUNCHER")
LAUNCHER_PORT = int(os.environ.get("LAUNCHER_PORT", "0"))


def free_launcher_port():
    """Pick a free core port whose core+1 (game proxy) is also free."""
    for _ in range(200):
        probe = socket.socket()
        try:
            probe.bind(("127.0.0.1", 0))
            port = probe.getsockname()[1]
        finally:
            probe.close()
        if port < 1024:
            continue
        try:
            sock = socket.socket()
            sock.bind(("127.0.0.1", port + 1))
            sock.close()
            return port
        except OSError:
            continue
    raise RuntimeError("could not find a free launcher port")


def frame(data: bytes) -> bytes:
    return struct.pack("<I", len(data)) + data


def recv_exact(sock: socket.socket, n: int, timeout: float):
    sock.settimeout(timeout)
    out = b""
    while len(out) < n:
        try:
            chunk = sock.recv(n - len(out))
        except socket.timeout:
            return None
        if not chunk:
            return None
        out += chunk
    return out


def recv_frame(sock: socket.socket, timeout: float):
    header = recv_exact(sock, 4, timeout)
    if not header:
        return None
    (length,) = struct.unpack("<I", header)
    data = recv_exact(sock, length, timeout) if length else b""
    if data is None:
        return None
    if data.startswith(b"ABG:"):
        data = zlib.decompress(data[4:])
    return data


def start_agent():
    proc = subprocess.Popen(
        [
            AGENT,
            "--no-browser",
            "--host",
            "--name",
            "Alice",
            "--key",
            "conformance",
            "--port",
            "0",
            "--p2p-port",
            "0",
            "--p2p-udp-port",
            "0",
            "--no-web",
            "--no-port-forward",
            "--no-peer-cache",
            "--no-auto-render",
            "--max-render-cars",
            "0",
        ],
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    game_port = None
    deadline = time.time() + 10
    while time.time() < deadline and game_port is None:
        line = proc.stdout.readline()
        if not line:
            break
        if line.startswith("GAME_PORT="):
            game_port = int(line.split("=", 1)[1])
    if not game_port:
        proc.kill()
        raise RuntimeError("agent did not report GAME_PORT")
    return proc, game_port


def main() -> int:
    if not LAUNCHER:
        print("BEAMMP_LAUNCHER must point at a built BeamMP-Launcher binary")
        return 2
    if not os.path.exists(AGENT):
        print(f"agent binary missing: {AGENT} (run cargo build --release)")
        return 2
    if not os.path.exists(LAUNCHER):
        print(f"launcher binary missing: {LAUNCHER}")
        return 2

    global LAUNCHER_PORT
    if LAUNCHER_PORT == 0:
        LAUNCHER_PORT = free_launcher_port()

    agent, game_port = start_agent()
    launcher = subprocess.Popen(
        [LAUNCHER, "--dev", "--port", str(LAUNCHER_PORT)],
        cwd=os.path.dirname(LAUNCHER) or ".",
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )

    ok = False
    try:
        time.sleep(1.5)
        core = socket.create_connection(("127.0.0.1", LAUNCHER_PORT), timeout=5)
        # The game's Direct Connect simply asks the launcher to dial this address.
        core.sendall(frame(f"C127.0.0.1:{game_port}".encode()))

        # The launcher listens for the game on core port + 1.
        game = None
        deadline = time.time() + 10
        while time.time() < deadline and game is None:
            try:
                game = socket.create_connection(
                    ("127.0.0.1", LAUNCHER_PORT + 1), timeout=1
                )
            except OSError:
                time.sleep(0.2)
        if game is None:
            raise RuntimeError("launcher never opened its game proxy port")

        frames = []
        saw_os = False
        deadline = time.time() + 20
        while time.time() < deadline:
            try:
                game.sendall(frame(b"A"))  # game heartbeat
            except OSError:
                break
            try:
                f = recv_frame(game, 0.3)
            except socket.timeout:
                continue
            if f is None:
                break
            frames.append(f)
            if not saw_os:
                car = (
                    b'{"pid":0,"vid":7,"jbm":"covet","pos":[1,2,3],'
                    b'"rot":[0,0,1,0],"vcf":{"paints":[]}}'
                )
                game.sendall(frame(b"Os:0:" + car))
                game.sendall(frame(b'Zp:0-7:{"pos":[1,2,3],"rot":[0,0,1,0]}'))
            if f.startswith(b"Os:USER:Alice:0-7:"):
                saw_os = True
            if (
                saw_os
                and any(x.startswith(b"SnAlice") for x in frames)
                and any(x.startswith(b"Ss") for x in frames)
            ):
                break

        # Time sync: binary `t` packet forwarded through the launcher; the agent
        # must echo the client's 8 time bytes and append an 8-byte server time.
        time_request = b"t" + struct.pack("<Q", 0x1122334455667788) + struct.pack("<H", 7)
        game.sendall(frame(time_request))
        time_response = None
        deadline = time.time() + 5
        while time.time() < deadline and time_response is None:
            f = recv_frame(game, 0.5)
            if f is None:
                break
            frames.append(f)
            if f.startswith(b"t"):
                time_response = f
        time_ok = (
            time_response is not None
            and len(time_response) == 17
            and time_response[1:9] == struct.pack("<Q", 0x1122334455667788)
        )

        # The launcher stores `M<level>` internally; ask the core for it.
        level = None
        core.sendall(frame(b"M"))
        for _ in range(10):
            r = recv_frame(core, 1.0)
            if r and r.startswith(b"M"):
                level = r[1:].decode("utf-8", "replace")
                break

        ok = (
            saw_os
            and any(x.startswith(b"SnAlice") for x in frames)
            and any(x.startswith(b"Ss") for x in frames)
            and any(x.startswith(b"Sp") for x in frames)
            and any(x.startswith(b"P0") for x in frames)
            and level == "/levels/gridmap_v2/info.json"
            and time_ok
        )
        print("frames received from agent through the real launcher:")
        for f in frames:
            print("  ", f[:100])
        print("level received from agent:", level)
        print("time sync response:", time_response)
        print("CONFORMANCE", "PASS" if ok else "FAIL")
    finally:
        launcher.terminate()
        agent.terminate()
        for proc in (launcher, agent):
            try:
                proc.wait(timeout=5)
            except Exception:
                proc.kill()
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
