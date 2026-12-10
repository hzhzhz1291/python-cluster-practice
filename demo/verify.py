"""Run acceptance checks on the actual three-machine QEMU lab."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import json
from pathlib import Path
import re
import subprocess
import threading
import time
from urllib.error import URLError
from urllib.request import build_opener, ProxyHandler, Request

from vms import LAB, NODES, PANEL_PORT, lock_lab, online, ssh, start, stop, wait_ssh

OPENER = build_opener(ProxyHandler({}))
TERMINATE_REPLICA = """
import os, signal, sys
from pathlib import Path

marker = b"CLUSTER_REPLICA_ID=" + sys.argv[1].encode("ascii")
for path in Path("/proc").iterdir():
    if not path.name.isdecimal():
        continue
    try:
        fields = (path / "environ").read_bytes().split(bytes([0]))
    except OSError:
        continue
    if marker in fields:
        os.kill(int(path.name), signal.SIGKILL)
        print(path.name)
        break
else:
    raise SystemExit("Replica process not found")
"""


def request(path, data=None):
    url = f"http://127.0.0.1:{PANEL_PORT}{path}"
    headers = {}
    if data is not None:
        headers = {"Authorization": f"Bearer {(LAB / 'operator.key').read_text().strip()}",
                   "Content-Type": "application/json"}
    req = Request(url, method="PUT" if data is not None else "GET",
                  data=None if data is None else json.dumps(data).encode(), headers=headers)
    with OPENER.open(req, timeout=8) as response:
        return json.load(response)


def scale(count, automatic=False):
    request("/scale", {"replicas": count, "automatic": automatic})


def healthy_on(state, node):
    return [replica for host in state["nodes"] if host["name"] == node
            and host["state"] == "online" for replica in host["replicas"] if replica["state"] == "running"]


def node_state(state, node):
    return next(host["state"] for host in state["nodes"] if host["name"] == node)


def guest_info(node):
    command = "hostname; systemd-detect-virt; cat /proc/sys/kernel/random/boot_id"
    fields = ssh(node, "sh", "-c", command, capture_output=True, text=True, timeout=12).stdout.splitlines()
    assert len(fields) == 3 and fields[0] == node and fields[1] in {"qemu", "kvm"}, fields
    return {"node": fields[0], "virtualization": fields[1], "boot_id": fields[2]}


def main(destination):
    snapshots = []

    def capture(label, condition, limit=75):
        deadline = time.monotonic() + limit
        state = None
        while time.monotonic() < deadline:
            try:
                state = request("/status")
            except (URLError, TimeoutError, ConnectionError):
                time.sleep(.25)
                continue
            if condition(state):
                snapshots.append({
                    "scenario": label, "at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                    "vm_power": {node: online(node) for node in NODES}, "status": state,
                })
                print(f"{label}: {state['healthy']} / {state['target']}", flush=True)
                return state
            time.sleep(.25)
        raise AssertionError(f"{label}: {state}")

    def scaled(count):
        return lambda state: state["healthy"] == count and state["target"] == count

    for node in NODES:
        wait_ssh(node)
    guests = [guest_info(node) for node in NODES]
    assert len({guest["boot_id"] for guest in guests}) == 3, guests
    stop("node-3")
    powered_off = {"node-3"}
    try:
        ssh("node-1", "sudo", "systemctl", "restart", "cluster-controller", timeout=15)
        capture("default",
                lambda state: scaled(2)(state) and healthy_on(state, "node-1")
                and healthy_on(state, "node-2") and node_state(state, "node-3") == "offline")

        scale(3)
        capture("manual_scale_up", scaled(3))
        scale(2)
        original = capture("manual_scale_down", scaled(2))
        victim = healthy_on(original, "node-1")[0]["id"]
        assert re.fullmatch(r"[a-f0-9]{12}", victim)
        killed = ssh("node-1", "sudo", "python3", "-c", TERMINATE_REPLICA, victim,
                     capture_output=True, text=True, timeout=12)
        capture("worker_replaced",
                lambda state: scaled(2)(state) and any(
                    replica["id"] == victim for replica in state["recent_stopped"]
                ) and all(replica["id"] != victim for replica in healthy_on(state, "node-1")))

        stop("node-2", force=True)
        powered_off.add("node-2")
        capture("node_2_powered_off",
                lambda state: scaled(2)(state) and node_state(state, "node-2") == "offline"
                and len(healthy_on(state, "node-1")) == 2)
        assert not online("node-2")
        assert all(request("/work")["node"] == "node-1" for _ in range(3))

        start("node-2")
        powered_off.remove("node-2")
        wait_ssh("node-2")
        restarted = guest_info("node-2")
        assert restarted["boot_id"] != guests[1]["boot_id"]
        capture("node_2_returned",
                lambda state: scaled(2)(state) and len(healthy_on(state, "node-1")) == 1
                and len(healthy_on(state, "node-2")) == 1)

        start("node-3")
        powered_off.remove("node-3")
        wait_ssh("node-3")
        capture("node_3_discovered",
                lambda state: node_state(state, "node-3") == "online")
        assert guest_info("node-3")["boot_id"] != guests[2]["boot_id"]
        scale(3)
        capture("node_3_received_replica", lambda state: scaled(3)(state) and
                all(len(healthy_on(state, node)) == 1 for node in NODES))
        replies = [request("/work") for _ in range(6)]
        assert {reply["node"] for reply in replies} == set(NODES)

        scale(2, automatic=True)
        capture("before_load", scaled(2))
        finished = threading.Event()

        def send_load():
            while not finished.is_set():
                request("/work")

        with ThreadPoolExecutor(max_workers=18) as pool:
            jobs = [pool.submit(send_load) for _ in range(18)]
            try:
                capture("automatic_scale_up",
                        lambda state: state["target"] >= 3 and state["healthy"] >= 3)
            finally:
                finished.set()
                for job in jobs:
                    job.result()
        capture("automatic_scale_down", scaled(2))
    finally:
        for node in powered_off:
            start(node)

    version = subprocess.check_output(["qemu-system-x86_64", "--version"], text=True).splitlines()[0]
    for entry in snapshots:
        entry["status"].pop("trend", None)
    destination.write_text(json.dumps({
        "hypervisor": version, "guests": guests, "node_2_after_reboot": restarted,
        "stopped_worker": {"id": victim, "pid": int(killed.stdout.strip())},
        "round_robin": replies, "scenarios": snapshots,
    }, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(f"Результаты: {destination}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--output", type=Path, default=Path("verification.json"))
    output = parser.parse_args().output
    with lock_lab():
        main(output)
