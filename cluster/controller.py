import asyncio
import logging
import os
import time
from collections import deque
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass, field
from pathlib import Path
from uuid import uuid4

import httpx
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import ValidationError

from cluster.auth import authorize, secret
from cluster.model import Inventory, Node, Replica, Scale
from cluster.settings import Settings, load_settings

LOG = logging.getLogger(__name__)
WEB = Path(__file__).with_name("web")


@dataclass
class Host:
    node: Node
    failures: int = 0
    state: str = "waiting"
    replicas: dict[str, Replica] = field(default_factory=dict)
    pending_id: str | None = None
    pending_at: float = 0


class Cluster:
    def __init__(self, settings: Settings, http: httpx.AsyncClient, token: str):
        self.settings = settings
        self.http = http
        self.headers = {"Authorization": f"Bearer {token}"}
        self.hosts = {node.name: Host(node) for node in settings.nodes}
        self.target = self.baseline = settings.baseline
        self.automatic = True
        self.inflight = self.ordinal = self.sequence = 0
        self.events = deque(maxlen=50)
        self.recent_stopped = deque(maxlen=24)
        self.trend = deque(maxlen=60)
        self.pressure: str | None = None
        self.pressure_since = 0.0
        self.recovery_since: float | None = None
        self.last_recovery: float | None = None
        self.moving: tuple[str, str] | None = None
        self.event("target", "Задано начальное количество", str(self.target))

    def event(self, kind: str, title: str, detail: str):
        self.sequence += 1
        self.events.appendleft({"seq": self.sequence, "kind": kind, "title": title,
                                "detail": detail, "at": time.time()})
        LOG.info("%s: %s", title, detail)

    def set_target(self, target: int, reason: str):
        previous = self.target
        self.target = target
        if target != previous:
            self.event("target", reason, f"{previous} → {target}")

    def stopped(self, host: Host, replica: Replica, reason: str):
        self.recent_stopped.appendleft({
            "id": replica.id, "node": host.node.name, "state": "stopped",
            "started_at": replica.started_at, "uptime_s": round(max(0, time.time() - replica.started_at)),
            "reason": reason,
        })
        self.event("stop", reason, f"{host.node.name} · {replica.id}")

    def healthy(self):
        return [(host, replica) for host in self.hosts.values() if host.state == "online"
                for replica in host.replicas.values() if replica.state == "running"]

    def snapshot(self):
        now = time.time()
        return {
            "target": self.target, "baseline": self.baseline, "maximum": self.settings.maximum,
            "automatic": self.automatic, "healthy": len(self.healthy()), "inflight": self.inflight,
            "last_recovery_s": self.last_recovery, "trend": list(self.trend),
            "nodes": [
                {"name": host.node.name, "state": host.state, "capacity": host.node.capacity,
                 "replicas": [
                     {"id": replica.id, "state": replica.state if host.state == "online" else "unknown",
                      "started_at": replica.started_at,
                      "uptime_s": round(max(0, now - replica.started_at))}
                     for replica in host.replicas.values()
                 ]}
                for host in self.hosts.values()
            ],
            "recent_stopped": list(self.recent_stopped), "events": list(self.events),
        }

    @staticmethod
    def worker_url(host: Host, replica: Replica, path: str):
        return f"http://{host.node.address}:{replica.port}/{path}"

    async def probe(self, host: Host, replica: Replica) -> tuple[Replica, str]:
        state = "starting"
        try:
            response = await self.http.get(self.worker_url(host, replica, "health"), timeout=0.6)
            if response.is_success and response.json() == {"id": replica.id, "status": "ok"}:
                state = "running"
        except (httpx.HTTPError, ValueError):
            pass
        if state != "running" and time.time() - replica.started_at >= self.settings.startup_grace_s:
            state = "unhealthy"
        return replica, state

    async def inspect(self, host: Host) -> None:
        try:
            response = await self.http.get(f"{host.node.agent_url}/inventory", headers=self.headers)
            inventory = Inventory.model_validate(response.raise_for_status().json())
            start = host.node.replica_port
            if (inventory.node != host.node.name or
                    any(not start <= replica.port < start + host.node.capacity for replica in inventory.running)):
                raise ValueError("Inventory does not match configured node")
        except (httpx.HTTPError, ValueError, ValidationError):
            host.failures += 1
            if host.failures >= self.settings.down_after_checks and host.state != "offline":
                if any(r.state == "running" for r in host.replicas.values()):
                    self.recovery_since = self.recovery_since or time.monotonic()
                host.state = "offline"
                self.event("stop", "Узел недоступен", host.node.name)
            elif host.state == "online":
                host.state = "unreachable"

            return

        host.failures = 0
        if host.state in {"waiting", "offline"}:
            self.event("node", "Агент на связи", host.node.name)
        host.state = "online"
        observations = await asyncio.gather(*(self.probe(host, r) for r in inventory.running))
        missing = {replica.id: replica for replica in inventory.stopped}
        for id, previous in list(host.replicas.items()):
            if all(id != replica.id for replica in inventory.running):
                ended = missing.get(id, previous)
                if previous.state == "running":
                    self.recovery_since = self.recovery_since or time.monotonic()
                reason = "Реплика остановилась"
                if ended.exit_code is not None:
                    reason += f" (код {ended.exit_code})"
                self.stopped(host, ended, reason)
                del host.replicas[id]
        for replica, state in observations:
            previous = host.replicas.get(replica.id)
            if state == "unhealthy":
                if previous and previous.state == "running":
                    self.recovery_since = self.recovery_since or time.monotonic()
                # Keep the process out of the proxy while a stop is being retried.
                host.replicas[replica.id] = replica.model_copy(update={"state": "starting"})
                await self.remove(host, replica, "Реплика не прошла проверку здоровья")
                continue
            host.replicas[replica.id] = replica.model_copy(update={"state": state})
            if state == "running" and (previous is None or previous.state != "running"):
                self.event("replica", "Реплика готова", f"{host.node.name} · {replica.id}")
        if host.pending_id in host.replicas:
            host.pending_id = None

    async def remove(self, host: Host, replica: Replica, reason: str):
        try:
            response = await self.http.delete(f"{host.node.agent_url}/replicas/{replica.id}",
                                              headers=self.headers, timeout=4)
            response.raise_for_status()
        except httpx.HTTPError:
            return False
        host.replicas.pop(replica.id, None)
        self.stopped(host, replica, reason)
        return True

    async def start(self, host: Host):
        id = host.pending_id or uuid4().hex[:12]
        host.pending_id = id
        host.pending_at = time.monotonic()
        try:
            response = await self.http.put(f"{host.node.agent_url}/replicas/{id}", headers=self.headers,
                                           json=self.settings.launch.model_dump())
            replica = Replica.model_validate(response.raise_for_status().json())
            if replica.id != id:
                return False
        except (httpx.HTTPError, ValueError, ValidationError):
            return False
        host.replicas[id] = replica
        host.pending_id = None
        self.event("replica", "Запущена реплика", f"{host.node.name} · {id}")
        return True

    def autoscale(self):
        healthy = len(self.healthy())
        per_replica = self.inflight / max(1, healthy)
        now = time.monotonic()
        self.trend.append({"at": time.time(), "inflight": self.inflight, "healthy": healthy})
        if not self.automatic or healthy < self.target:
            self.pressure = None
            return
        direction = None
        if per_replica >= self.settings.high_inflight and self.target < self.settings.maximum:
            direction = "up"
        elif per_replica <= self.settings.low_inflight and self.target > self.baseline:
            direction = "down"
        if direction != self.pressure:
            self.pressure, self.pressure_since = direction, now
        if direction == "up" and now - self.pressure_since >= self.settings.scale_up_s:
            capacity = sum(h.node.capacity for h in self.hosts.values() if h.state == "online")
            if capacity > self.target:
                self.set_target(self.target + 1, "Автомасштабирование по нагрузке")
                self.pressure = None
        elif direction == "down" and now - self.pressure_since >= self.settings.scale_down_s:
            self.set_target(self.target - 1, "Нагрузка снизилась")
            self.pressure = None

    async def reconcile(self):
        await asyncio.gather(*(self.inspect(host) for host in self.hosts.values()))
        self.autoscale()
        online = [host for host in self.hosts.values() if host.state == "online"]
        if not online:
            return

        pending_offline = sum(len(host.replicas) for host in self.hosts.values()
                              if host.state == "unreachable")
        active = sum(len(host.replicas) for host in online)
        blocked = set()
        for host in online:
            if host.pending_id:
                if active + pending_offline < self.target and await self.start(host):
                    active += 1
                elif active + pending_offline >= self.target and time.monotonic() - host.pending_at > 3:
                    host.pending_id = None
                blocked.add(host.node.name)
        while active + pending_offline < self.target:
            candidates = [host for host in online if len(host.replicas) < host.node.capacity
                          and host.node.name not in blocked]
            if not candidates:
                break
            host = min(candidates, key=lambda h: (len(h.replicas), h.node.name))
            if await self.start(host):
                active += 1
            else:
                blocked.add(host.node.name)

        busy_source = None
        if self.moving:
            source_name, recipient_name = self.moving
            recipient = self.hosts[recipient_name]
            moved = any(r.state == "starting" for r in recipient.replicas.values())
            if not moved or recipient.state != "online":
                candidate = self.hosts[source_name]
                if candidate.state == "online" and candidate.replicas:
                    busy_source = candidate
                self.moving = None
            elif active == self.target + 1 and len(self.healthy()) >= self.target:
                return

        while active > self.target:
            host = busy_source or max(online, key=lambda h: (len(h.replicas), h.node.name))
            busy_source = None
            if not host.replicas:
                break
            replica = max(host.replicas.values(),
                          key=lambda r: (r.state != "running", r.started_at, r.id))
            if not await self.remove(host, replica, "Остановлена лишняя реплика"):
                break
            active -= 1

        # On a recovered or added host, start the recipient first. The next cycle
        # removes the excess from the busiest host once the new process is healthy.
        if self.moving is None and len(online) > 1 and active == self.target and len(self.healthy()) >= self.target:
            source = max(online, key=lambda h: len(h.replicas))
            recipient = min(online, key=lambda h: len(h.replicas))
            if len(source.replicas) - len(recipient.replicas) > 1 and len(recipient.replicas) < recipient.node.capacity:
                if await self.start(recipient):
                    self.moving = (source.node.name, recipient.node.name)
                    self.event("node", "Реплики перераспределяются", f"{source.node.name} → {recipient.node.name}")

        if self.recovery_since is not None and len(self.healthy()) >= self.target:
            self.last_recovery = round(time.monotonic() - self.recovery_since, 1)
            self.recovery_since = None
            self.event("node", "Количество реплик восстановлено", f"{self.target} · {self.last_recovery} с")

    async def dispatch(self):
        candidates = sorted(self.healthy(), key=lambda entry: (entry[0].node.name, entry[1].id))
        if not candidates:
            raise HTTPException(503, "Доступных реплик пока нет")
        if self.inflight >= 96:
            raise HTTPException(429, "Слишком много одновременных запросов")
        start = self.ordinal % len(candidates)
        self.ordinal += 1
        self.inflight += 1
        try:
            for host, replica in candidates[start:] + candidates[:start]:
                try:
                    response = await self.http.get(self.worker_url(host, replica, "work"), timeout=2.2)
                    data = response.raise_for_status().json()
                    if data.get("replica") == replica.id and data.get("node") == host.node.name:
                        return data
                except (httpx.HTTPError, ValueError, AttributeError):
                    continue
            raise HTTPException(503, "Реплики не ответили")
        finally:
            self.inflight -= 1


def create_app(settings: Settings, internal_token: str, operator_token: str):
    @asynccontextmanager
    async def lifespan(app: FastAPI):
        async with httpx.AsyncClient(timeout=1.2, trust_env=False) as http:
            state = Cluster(settings, http, internal_token)
            app.state.cluster = state

            async def monitor():
                while True:
                    try:
                        await state.reconcile()
                    except Exception:
                        LOG.exception("Ошибка цикла сверки кластера")
                    await asyncio.sleep(settings.interval_s)

            task = asyncio.create_task(monitor())
            try:
                yield
            finally:
                task.cancel()
                with suppress(asyncio.CancelledError):
                    await task

    app = FastAPI(title="Панель кластера", lifespan=lifespan, docs_url=None,
                  redoc_url=None, openapi_url=None)
    app.mount("/static", StaticFiles(directory=WEB), name="static")

    @app.get("/", include_in_schema=False)
    async def panel():
        return FileResponse(WEB / "index.html")

    @app.get("/status")
    async def status(request: Request):
        return request.app.state.cluster.snapshot()

    @app.get("/work")
    async def work(request: Request):
        return await request.app.state.cluster.dispatch()

    @app.put("/scale")
    async def scale(request: Request, change: Scale):
        authorize(request, operator_token)
        cluster = request.app.state.cluster
        if change.replicas > settings.maximum:
            raise HTTPException(422, f"Максимум реплик: {settings.maximum}")
        cluster.baseline = change.replicas
        cluster.automatic = change.automatic
        cluster.pressure = None
        cluster.set_target(change.replicas, "Количество изменено оператором")
        return {"target": cluster.target, "automatic": cluster.automatic}

    return app


def from_env():
    return create_app(load_settings(Path(os.environ["CLUSTER_SETTINGS"])),
                      secret("CLUSTER_INTERNAL_TOKEN"), secret("CLUSTER_OPERATOR_TOKEN"))
