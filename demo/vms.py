"""Manage the local QEMU lab. All host-side listeners bind to loopback."""
import argparse
from contextlib import contextmanager
import fcntl
import hashlib
import json
import os
from pathlib import Path
import secrets
import shlex
import shutil
import socket
import subprocess
import time
from urllib.request import urlretrieve

ROOT = Path(__file__).resolve().parents[1]
LAB = Path(os.environ.get("CLUSTER_VM_DIR", Path.home() / ".cache/python-cluster-practice")).resolve()
NODES = {"node-1": 1, "node-2": 2, "node-3": 3}
IMAGE = "ubuntu-24.04-minimal-cloudimg-amd64.img"
RELEASE = "https://cloud-images.ubuntu.com/minimal/releases/noble/release/"
PANEL_PORT = 19480


@contextmanager
def lock_lab():
    LAB.mkdir(mode=0o700, parents=True, exist_ok=True)
    with (LAB / "lab.lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise SystemExit("Стенд занят другой операцией") from None
        yield


def run(*command, **kwargs):
    return subprocess.run(command, check=True, **kwargs)


def secret(path):
    if not path.exists():
        descriptor = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
        with os.fdopen(descriptor, "w", encoding="ascii") as file:
            file.write(secrets.token_urlsafe(32) + "\n")
    return path.read_text().strip()


def private_ip(node):
    return f"192.168.77.{10 + NODES[node]}"


def ssh_args(node):
    return [
        "-F", "/dev/null", "-i", str(LAB / "ssh-key"), "-p", str(19420 + NODES[node]),
        "-o", "BatchMode=yes", "-o", "IdentitiesOnly=yes", "-o", "ConnectTimeout=3",
        "-o", "StrictHostKeyChecking=accept-new", "-o", f"UserKnownHostsFile={LAB / 'known_hosts'}",
    ]


def ssh(node, *command, **kwargs):
    return run("ssh", *ssh_args(node), "ubuntu@127.0.0.1", shlex.join(command), **kwargs)


def prepare_image(source=None):
    target = LAB / IMAGE
    if target.exists():
        return target
    sums, _ = urlretrieve(RELEASE + "SHA256SUMS", LAB / "SHA256SUMS")
    expected = next(
        line.split()[0] for line in Path(sums).read_text().splitlines()
        if line.split()[-1].lstrip("*") == IMAGE
    )
    pending = target.with_suffix(".download")
    if source:
        shutil.copyfile(source, pending)
    else:
        print("Загрузка образа Ubuntu 24.04", flush=True)
        urlretrieve(RELEASE + IMAGE, pending)
    with pending.open("rb") as stream:
        actual = hashlib.file_digest(stream, "sha256").hexdigest()
    if actual != expected:
        raise RuntimeError("Контрольная сумма образа Ubuntu не совпала")
    pending.replace(target)
    return target


def firmware():
    for path in (Path("/usr/share/OVMF"), Path("/usr/share/edk2-ovmf/x64")):
        for code, vars in (("OVMF_CODE_4M.fd", "OVMF_VARS_4M.fd"), ("OVMF_CODE.fd", "OVMF_VARS.fd")):
            if (path / code).is_file() and (path / vars).is_file():
                return path / code, path / vars
    raise RuntimeError("Установите OVMF для загрузки Ubuntu через UEFI")


def prepare_node(node, image):
    folder = LAB / node
    if (folder / "machine.qcow2").exists() and (folder / "seed.iso").exists():
        return folder
    folder.mkdir(mode=0o700, exist_ok=True)
    index = NODES[node]
    key = (LAB / "ssh-key.pub").read_text().strip()
    (folder / "user-data").write_text(
        f"#cloud-config\nhostname: {node}\nmanage_etc_hosts: true\n"
        "users:\n  - name: ubuntu\n    groups: [sudo]\n    shell: /bin/bash\n"
        "    sudo: ['ALL=(ALL) NOPASSWD:ALL']\n    lock_passwd: true\n"
        f"    ssh_authorized_keys:\n      - {key}\nssh_pwauth: false\n"
        "runcmd:\n  - [ssh-keygen, -A]\n"
        "  - [systemctl, disable, --now, ssh.socket]\n"
        "  - [systemctl, enable, --now, ssh.service]\n"
    )
    (folder / "meta-data").write_text(f"instance-id: cluster-practice-{node}\nlocal-hostname: {node}\n")
    (folder / "network-config").write_text(
        "version: 2\nethernets:\n  uplink:\n"
        f"    match: {{macaddress: '52:54:00:77:00:{index:02x}'}}\n"
        "    dhcp4: false\n    addresses: [10.0.2.15/24]\n    routes: [{to: default, via: 10.0.2.2}]\n    nameservers: {addresses: [10.0.2.3]}\n    optional: true\n"
        "  cluster:\n"
        f"    match: {{macaddress: '52:54:00:77:01:{index:02x}'}}\n"
        f"    addresses: [{private_ip(node)}/24]\n    dhcp4: false\n    optional: true\n"
    )
    run("cloud-localds", "--network-config", str(folder / "network-config"),
        str(folder / "seed.iso"), str(folder / "user-data"), str(folder / "meta-data"))
    if not (folder / "machine.qcow2").exists():
        run("qemu-img", "create", "-q", "-f", "qcow2", "-F", "qcow2", "-b", str(image),
            str(folder / "machine.qcow2"), "5G")
    return folder


def qmp(node, command):
    with socket.socket(socket.AF_UNIX) as link:
        link.settimeout(4)
        link.connect(str(LAB / node / "qmp.sock"))
        with link.makefile("rwb") as stream:
            json.loads(stream.readline())
            for action in ("qmp_capabilities", command):
                stream.write(json.dumps({"execute": action}).encode() + b"\n")
                stream.flush()
                while message := stream.readline():
                    response = json.loads(message)
                    if "error" in response:
                        raise RuntimeError(f"QMP {node}: {response['error']}")
                    if "return" in response:
                        break
                else:
                    if action != "quit":
                        raise RuntimeError(f"QEMU закрыл соединение с {node}")
            return response.get("return")


def online(node):
    try:
        return bool(qmp(node, "query-status")["running"])
    except (OSError, KeyError):
        return False


def start(node):
    if online(node):
        return
    folder = LAB / node
    index = NODES[node]
    code, vars = firmware()
    nvram = folder / "vars.fd"
    if not nvram.exists():
        shutil.copyfile(vars, nvram)
    (folder / "qmp.sock").unlink(missing_ok=True)
    accelerator = "kvm:tcg" if os.access("/dev/kvm", os.R_OK | os.W_OK) else "tcg"
    run(
        "qemu-system-x86_64", "-name", f"cluster-practice-{node}",
        "-machine", f"q35,accel={accelerator}", "-smp", "1", "-m", "768",
        "-display", "none", "-monitor", "none", "-daemonize",
        "-serial", f"file:{folder / 'serial.log'}", "-qmp", f"unix:{folder / 'qmp.sock'},server=on,wait=off",
        "-drive", f"if=pflash,format=raw,readonly=on,file={code}",
        "-drive", f"if=pflash,format=raw,file={nvram}",
        "-drive", f"if=virtio,format=qcow2,file={folder / 'machine.qcow2'}",
        "-drive", f"if=virtio,format=raw,readonly=on,file={folder / 'seed.iso'}",
        "-netdev", f"user,id=uplink,hostfwd=tcp:127.0.0.1:{19420 + index}-:22",
        "-device", f"virtio-net-pci,netdev=uplink,mac=52:54:00:77:00:{index:02x}",
        "-netdev", "socket,id=lan,mcast=230.44.77.1:19410,localaddr=127.0.0.1",
        "-device", f"virtio-net-pci,netdev=lan,mac=52:54:00:77:01:{index:02x}",
    )


def stop(node, *, force=False):
    if online(node):
        qmp(node, "quit" if force else "system_powerdown")
        wait_until(lambda: not online(node), f"выключение {node}", limit=45)


def wait_until(check, hint, limit=120):
    cutoff = time.monotonic() + limit
    while time.monotonic() < cutoff:
        if check():
            return
        time.sleep(1)
    raise RuntimeError(f"Истекло время ожидания: {hint}")


def wait_ssh(node):
    def connected():
        try:
            ssh(node, "true", stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=6)
            return True
        except (subprocess.CalledProcessError, subprocess.TimeoutExpired):
            return False
    wait_until(connected, f"SSH {node}", limit=240)


def inventory():
    options = shlex.join(ssh_args("node-1")[:4] + ssh_args("node-1")[6:])
    # Ansible already passes ansible_port; retain only the authentication options.
    rows = ["[controller]", "node-1", "", "[workers]"]
    for node, index in NODES.items():
        rows.append(f"{node} ansible_host=127.0.0.1 ansible_port={19420 + index} private_ip={private_ip(node)}")
    rows.extend(["", "[all:vars]", "ansible_user=ubuntu",
                 f"ansible_ssh_common_args={options}", ""])
    target = LAB / "inventory.ini"
    target.write_text("\n".join(rows))
    return target


def forward():
    control = LAB / "panel.sock"
    command = ["ssh", *ssh_args("node-1"), "-S", str(control)]
    target = "ubuntu@127.0.0.1"
    if control.exists() and subprocess.run(
        [*command, "-O", "check", target], capture_output=True
    ).returncode == 0:
        return
    control.unlink(missing_ok=True)
    run(*command, "-M", "-fNT", "-o", "ExitOnForwardFailure=yes",
        "-o", "ServerAliveInterval=10", "-o", "ServerAliveCountMax=2",
        "-L", f"127.0.0.1:{PANEL_PORT}:127.0.0.1:8100", target)


def provision(source=None):
    LAB.mkdir(mode=0o700, parents=True, exist_ok=True)
    if not (LAB / "ssh-key").exists():
        run("ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-f", str(LAB / "ssh-key"))
    image = prepare_image(source)
    for node in NODES:
        prepare_node(node, image)
        start(node)
    for node in NODES:
        wait_ssh(node)
        ssh(node, "cloud-init", "status", "--wait", timeout=60)
        wait_ssh(node)
        print(f"SSH доступен: {node}", flush=True)

    env = dict(os.environ, CLUSTER_INTERNAL_TOKEN=secret(LAB / "internal.key"),
               CLUSTER_OPERATOR_TOKEN=secret(LAB / "operator.key"),
               ANSIBLE_HOST_KEY_CHECKING="True")
    run("ansible-playbook", "-i", str(inventory()), str(ROOT / "deploy/cluster.yml"), env=env)
    for node in NODES:
        ssh(node, "sudo", "sync", timeout=20)
    forward()
    print(f"Панель: http://127.0.0.1:{PANEL_PORT}/")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("action", choices=["up", "start", "stop", "status"])
    parser.add_argument("node", nargs="?", choices=[*NODES, "all"], default="all")
    parser.add_argument("--image", type=Path)
    args = parser.parse_args()
    if args.action == "up":
        provision(args.image)
        return
    nodes = NODES if args.node == "all" else [args.node]
    for node in nodes:
        if args.action == "start":
            start(node)
        elif args.action == "stop":
            stop(node)
        print(f"{node}: {'on' if online(node) else 'off'}")
    if args.action == "start" and "node-1" in nodes:
        wait_ssh("node-1")
        forward()


if __name__ == "__main__":
    with lock_lab():
        main()
