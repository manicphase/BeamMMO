#!/usr/bin/env python3
"""Optional full-session test: two real BeamMP Launchers + two agents.

This proves the whole path used by BeamNG.drive:

    fake game A -> real launcher A -> agent A <-- P2P --> agent B
                                     -> real launcher B -> fake game B

Each fake game speaks the game-side protocol on the launcher's proxy port
(launcher port + 1), sends a vehicle spawn and positions, and must receive the
other player's spawn and positions.

Usage:
    cargo build --release
    BEAMMP_LAUNCHER=/path/to/BeamMP-Launcher \\
        python3 tools/two_launcher_session.py

Optional env vars:
    BEAMMP_AGENT   path to beam-p2p-agent
    PORT_A / PORT_B  launcher core ports (default 4600 / 4700)
"""

import os
import shutil
import socket
import struct
import subprocess
import sys
import tempfile
import time
import zlib

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
AGENT = os.environ.get(
    "BEAMMP_AGENT", os.path.join(ROOT, "target", "release", "beam-p2p-agent")
)
LAUNCHER = os.environ.get("BEAMMP_LAUNCHER")
PORT_A = int(os.environ.get("PORT_A", "0"))
PORT_B = int(os.environ.get("PORT_B", "0"))


def free_launcher_port(avoid=()):
    """Pick a free core port whose core+1 (game proxy) is also free."""
    for _ in range(200):
        probe = socket.socket()
        try:
            probe.bind(("127.0.0.1", 0))
            port = probe.getsockname()[1]
        finally:
            probe.close()
        if port < 1024 or port in avoid:
            continue
        proxies = []
        try:
            for candidate in (port + 1,):
                sock = socket.socket()
                sock.bind(("127.0.0.1", candidate))
                proxies.append(sock)
        except OSError:
            continue
        finally:
            for sock in proxies:
                sock.close()
        return port
    raise RuntimeError("could not find a free launcher port")


def frame(data: bytes) -> bytes:
    return struct.pack("<I", len(data)) + data


def recv_exact(sock, n, timeout):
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


def recv_frame(sock, timeout=5.0):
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


def start_agent(args):
    proc = subprocess.Popen(
        [AGENT, "--no-browser"] + args,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    game_port = endpoint = None
    deadline = time.time() + 10
    while time.time() < deadline and (game_port is None or endpoint is None):
        line = proc.stdout.readline()
        if not line:
            break
        if line.startswith("GAME_PORT="):
            game_port = int(line.split("=", 1)[1])
        elif line.startswith("P2P_ENDPOINT="):
            endpoint = line.strip().split("=", 1)[1]
    if not game_port or not endpoint:
        proc.kill()
        raise RuntimeError("agent did not report GAME_PORT/P2P_ENDPOINT")
    return proc, game_port, endpoint


def start_launcher(core_port):
    workdir = tempfile.mkdtemp(prefix="beammp-launcher-")
    binary = os.path.join(workdir, "BeamMP-Launcher")
    shutil.copy(LAUNCHER, binary)
    proc = subprocess.Popen(
        [binary, "--dev", "--port", str(core_port)],
        cwd=workdir,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    return proc, workdir


def join(core_port, agent_game_port):
    core = None
    deadline = time.time() + 10
    while time.time() < deadline and core is None:
        try:
            core = socket.create_connection(("127.0.0.1", core_port), timeout=1)
        except OSError:
            time.sleep(0.2)
    if core is None:
        raise RuntimeError(f"launcher on {core_port} never opened its core port")
    # This is exactly what BeamMP's Direct Connect sends to the launcher.
    core.sendall(frame(f"C127.0.0.1:{agent_game_port}".encode()))
    game = None
    deadline = time.time() + 10
    while time.time() < deadline and game is None:
        try:
            game = socket.create_connection(("127.0.0.1", core_port + 1), timeout=1)
        except OSError:
            time.sleep(0.2)
    if game is None:
        raise RuntimeError(f"launcher on {core_port} never opened its game proxy")
    return core, game


def car_json(vid, pos):
    return (
        '{"pid":0,"vid":%d,"jbm":"covet","pos":[%f,0,0],'
        '"rot":[0,0,1,0],"vcf":{"paints":[]}}' % (vid, pos)
    )


def pos_json(pos):
    return (
        '{"pos":[%f,0,0],"rot":[0,0,1,0],"vel":[0,0,0],'
        '"rvel":[0,0,0],"tim":1.0,"ping":0.01}' % pos
    )


def main() -> int:
    if not LAUNCHER or not os.path.exists(LAUNCHER):
        print("BEAMMP_LAUNCHER must point at a built BeamMP-Launcher binary")
        return 2
    if not os.path.exists(AGENT):
        print(f"agent binary missing: {AGENT} (run cargo build --release)")
        return 2

    global PORT_A, PORT_B
    if PORT_A == 0:
        PORT_A = free_launcher_port()
    if PORT_B == 0:
        PORT_B = free_launcher_port(avoid=(PORT_A, PORT_A + 1, PORT_A - 1))

    agent_a, game_a_port, endpoint = start_agent(
        [
            "--host",
            "--name",
            "Alice",
            "--key",
            "twolaunch",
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
        ]
    )
    agent_b, game_b_port, _ = start_agent(
        [
            "--name",
            "Bob",
            "--key",
            "twolaunch",
            "--port",
            "0",
            "--p2p-port",
            "0",
            "--p2p-udp-port",
            "0",
            "--seed",
            endpoint,
            "--no-web",
            "--no-port-forward",
            "--no-peer-cache",
            "--no-auto-render",
            "--max-render-cars",
            "0",
        ]
    )
    la, dir_a = start_launcher(PORT_A)
    lb, dir_b = start_launcher(PORT_B)
    ok = False
    try:
        # Keep the core sockets referenced: closing the game's core connection
        # makes the real launcher tear the session down.
        core_a, game_a = join(PORT_A, game_a_port)
        core_b, game_b = join(PORT_B, game_b_port)

        game_a.sendall(frame(b"Os:0:" + car_json(111, 0.0).encode()))
        game_b.sendall(frame(b"Os:0:" + car_json(222, 20.0).encode()))

        frames_a, frames_b = [], []
        deadline = time.time() + 25
        while time.time() < deadline:
            try:
                game_a.sendall(frame(b"A"))
                game_b.sendall(frame(b"A"))
                game_a.sendall(frame(b"Zp:0-111:" + pos_json(0.0).encode()))
                game_b.sendall(frame(b"Zp:0-222:" + pos_json(20.0).encode()))
            except OSError:
                break
            for game, frames in ((game_a, frames_a), (game_b, frames_b)):
                try:
                    f = recv_frame(game, 0.2)
                except socket.timeout:
                    continue
                if f:
                    frames.append(f)

            a_ok = any(x.startswith(b"Os:USER:Bob:") for x in frames_a) and any(
                x.startswith(b"Zp:") and b"-222:" in x for x in frames_a
            )
            b_ok = any(x.startswith(b"Os:USER:Alice:") for x in frames_b) and any(
                x.startswith(b"Zp:") and b"-111:" in x for x in frames_b
            )
            if a_ok and b_ok:
                ok = True
                break
            time.sleep(0.05)

        print("Game A received:")
        for f in frames_a[-6:]:
            print("  ", f[:100])
        print("Game B received:")
        for f in frames_b[-6:]:
            print("  ", f[:100])
        print("TWO-LAUNCHER SESSION", "PASS" if ok else "FAIL")
    except Exception:
        for label, workdir in (("A", dir_a), ("B", dir_b)):
            try:
                print(f"---- launcher {label} log ----")
                print(open(os.path.join(workdir, "Launcher.log")).read()[-2500:])
            except Exception as exc:
                print("no log:", exc)
        raise
    finally:
        for proc in (la, lb, agent_a, agent_b):
            proc.terminate()
        for proc in (la, lb, agent_a, agent_b):
            try:
                proc.wait(timeout=3)
            except Exception:
                proc.kill()
        shutil.rmtree(dir_a, ignore_errors=True)
        shutil.rmtree(dir_b, ignore_errors=True)
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
