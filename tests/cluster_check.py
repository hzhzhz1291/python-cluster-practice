"""Integration checks with real HTTP servers and Linux worker processes."""
import asyncio
import json
import os
import signal
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from secrets import token_urlsafe

import httpx

ROOT = Path(__file__).resolve().parents[1]
CONTROLLER = "http://127.0.0.1:18100"
NODES = {
    name: {"name": name, "address": f"127.0.0.{index}", "agent_port": 18200,
           "replica_port": 18300, "capacity": 4}
    for index, name in enumerate(("node-1", "node-2", "node-3"), 11)
}


def serve(module, address, port, **settings):
    env = dict(os.environ, **settings)
    return subprocess.Popen(
        [sys.executable, "-m", "uvicorn", f"cluster.{module}:from_env", "--factory",
         "--host", address, "--port", str(port), "--log-level", "warning"],
        cwd=ROOT, env=env, start_new_session=True,
    )


def stop_group(process):
    try:
        os.killpg(process.pid, signal.SIGTERM)
        process.wait(timeout=6)
    except ProcessLookupError:
        pass
    except subprocess.TimeoutExpired:
        os.killpg(process.pid, signal.SIGKILL)
        process.wait(timeout=6)


def kill_replica(replica):
    marker = b"CLUSTER_REPLICA_ID=" + replica.encode("ascii")
    for entry in Path("/proc").iterdir():
        if not entry.name.isdecimal():
            continue
        try:
            env = (entry / "environ").read_bytes().split(b"\0")
        except OSError:
            continue
        if marker in env:
            os.kill(int(entry.name), signal.SIGKILL)
            return
    raise AssertionError(f"Worker {replica} not found")


async def verify(config):
    internal = token_urlsafe(32)
    operator = token_urlsafe(32)
    processes = []

    def agent(name):
        address = NODES[name]["address"]
        process = serve("agent", address, 18200, CLUSTER_NODE=name, CLUSTER_NODE_IP=address,
                        CLUSTER_AGENT_PORT="18200", CLUSTER_REPLICA_PORT="18300",
                        CLUSTER_INTERNAL_TOKEN=internal)
        processes.append(process)
        return process

    try:
        agent("node-1")
        second = agent("node-2")
        processes.append(serve("controller", "127.0.0.1", 18100,
                               CLUSTER_SETTINGS=str(config), CLUSTER_INTERNAL_TOKEN=internal,
                               CLUSTER_OPERATOR_TOKEN=operator))
        async with httpx.AsyncClient(base_url=CONTROLLER, trust_env=False, timeout=5) as client:
            async def until(condition, explanation, timeout=28):
                deadline = time.monotonic() + timeout
                status = None
                while time.monotonic() < deadline:
                    try:
                        status = (await client.get("/status")).raise_for_status().json()
                    except httpx.HTTPError:
                        pass
                    if status and condition(status):
                        print(f"PASS {explanation}", flush=True)
                        return status
                    await asyncio.sleep(.2)
                raise AssertionError(f"{explanation}: {status}")

            def host(status, name):
                return next(node for node in status["nodes"] if node["name"] == name)

            def scaled(n):
                return lambda s: s["healthy"] == n and s["target"] == n and sum(
                    len(node["replicas"]) for node in s["nodes"] if node["state"] == "online"
                ) == n

            async def scale(n, automatic=False):
                response = await client.put("/scale", json={"replicas": n, "automatic": automatic},
                                            headers={"Authorization": f"Bearer {operator}"})
                assert response.raise_for_status().json()["target"] == n

            status = await until(scaled(2), "startup reaches 2 healthy replicas")
            assert [len(node["replicas"]) for node in status["nodes"]] == [1, 1, 0]
            assert (await client.put("/scale", json={"replicas": 3})).status_code == 401
            assert (await client.get("http://127.0.0.11:18200/inventory")).status_code == 401
            print("PASS operator and agent endpoints require their tokens", flush=True)
            replies = [(await client.get("/work")).raise_for_status().json()["replica"] for _ in range(4)]
            assert replies[0] == replies[2] and replies[1] == replies[3] and replies[0] != replies[1]
            print("PASS round-robin routes across both replicas", flush=True)

            await scale(3)
            await until(scaled(3), "manual scale up to 3")
            await scale(2)
            status = await until(scaled(2), "manual scale down to 2")
            victim = host(status, "node-1")["replicas"][0]["id"]
            kill_replica(victim)
            await until(lambda s: scaled(2)(s) and any(
                row["id"] == victim for row in s["recent_stopped"]
            ) and s["last_recovery_s"] is not None, "dead worker is recorded and replaced")

            stop_group(second)
            status = await until(lambda s: scaled(2)(s) and host(s, "node-2")["state"] == "offline",
                                 "agent and workers lost, capacity restored on node-1")
            assert all(r["state"] == "unknown" for r in host(status, "node-2")["replicas"])
            assert {(await client.get("/work")).raise_for_status().json()["node"] for _ in range(3)} == {"node-1"}
            agent("node-2")
            await until(lambda s: scaled(2)(s) and [len(h["replicas"]) for h in s["nodes"]] == [1, 1, 0],
                        "recovered node receives a replica")
            agent("node-3")
            await until(lambda s: host(s, "node-3")["state"] == "online", "new node discovered")
            await scale(3)
            await until(lambda s: scaled(3)(s) and len(host(s, "node-3")["replicas"]) == 1,
                        "scale up places replica on node-3")

            await scale(2, automatic=True)
            await until(scaled(2), "automatic mode starts from baseline 2")
            done = asyncio.Event()

            async def load():
                while not done.is_set():
                    (await client.get("/work")).raise_for_status()

            burst = [asyncio.create_task(load()) for _ in range(18)]
            try:
                await until(lambda s: s["target"] > 2 and s["healthy"] >= 3, "auto scale up under real HTTP load")
            finally:
                done.set()
                await asyncio.gather(*burst)
            status = await until(scaled(2), "auto scale down after traffic stops")
            assert any(event["title"] == "Нагрузка снизилась" for event in status["events"])
            if screenshot := os.environ.get("CLUSTER_SCREENSHOT"):
                browser_python = os.environ["CLUSTER_BROWSER_PYTHON"]
                subprocess.run([browser_python, str(ROOT / "tests" / "panel_check.py"), screenshot],
                               check=True, timeout=40)
    finally:
        for process in reversed(processes):
            stop_group(process)


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as tmp:
        config = Path(tmp) / "cluster.json"
        config.write_text(json.dumps({
            "nodes": list(NODES.values()), "baseline": 2, "maximum": 3,
            "launch": {"work_ms": 220}, "interval_s": .3, "startup_grace_s": 4,
            "scale_up_s": 0.9, "scale_down_s": 1.8
        }), encoding="utf-8")
        asyncio.run(verify(config))
