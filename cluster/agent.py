import asyncio
import os
import sys
import time
from collections import deque
from contextlib import asynccontextmanager
from dataclasses import dataclass

from fastapi import Depends, FastAPI, HTTPException, Request

from cluster.auth import authorize, secret
from cluster.model import Inventory, Launch, Node, Replica, ReplicaId


@dataclass
class Process:
    process: asyncio.subprocess.Process
    replica: Replica
    launch: Launch


def create_app(node: Node, token: str) -> FastAPI:
    live: dict[str, Process] = {}
    stopped: deque[Replica] = deque(maxlen=32)
    lock = asyncio.Lock()

    def reap() -> None:
        for id, child in list(live.items()):
            if child.process.returncode is not None:
                stopped.append(child.replica.model_copy(update={
                    "state": "stopped", "exit_code": child.process.returncode,
                }))
                del live[id]

    async def stop(child: Process) -> None:
        if child.process.returncode is None:
            try:
                child.process.terminate()
            except ProcessLookupError:
                pass
            try:
                await asyncio.wait_for(child.process.wait(), 2)
            except TimeoutError:
                try:
                    child.process.kill()
                except ProcessLookupError:
                    pass
                await child.process.wait()

    @asynccontextmanager
    async def lifespan(_: FastAPI):
        yield
        async with lock:
            await asyncio.gather(*(stop(child) for child in live.values()))

    def internal(request: Request) -> None:
        authorize(request, token)

    app = FastAPI(lifespan=lifespan, docs_url=None, redoc_url=None, openapi_url=None,
                  dependencies=[Depends(internal)])

    @app.get("/inventory", response_model=Inventory)
    async def inventory():
        async with lock:
            reap()
            return Inventory(node=node.name, running=[child.replica for child in live.values()],
                             stopped=list(stopped))

    @app.put("/replicas/{id}", response_model=Replica)
    async def start(id: ReplicaId, launch: Launch):
        async with lock:
            reap()
            if child := live.get(id):
                if child.launch != launch:
                    raise HTTPException(409, "Конфигурация этой реплики уже задана")
                return child.replica
            occupied = {child.replica.port for child in live.values()}
            port = next((p for p in range(node.replica_port, node.replica_port + node.capacity)
                         if p not in occupied), None)
            if port is None:
                raise HTTPException(409, "Свободных мест для реплик нет")
            env = os.environ.copy()
            for key in ("CLUSTER_INTERNAL_TOKEN", "CLUSTER_OPERATOR_TOKEN"):
                env.pop(key, None)
            env.update(CLUSTER_REPLICA_ID=id, CLUSTER_NODE=node.name, CLUSTER_WORK_MS=str(launch.work_ms))
            process = await asyncio.create_subprocess_exec(
                sys.executable, "-m", "uvicorn", "cluster.worker:app",
                "--host", str(node.address), "--port", str(port),
                "--log-level", "warning", "--no-access-log", env=env,
            )
            replica = Replica(id=id, port=port, started_at=time.time(), state="starting")
            live[id] = Process(process, replica, launch)
            return replica

    @app.delete("/replicas/{id}", status_code=204)
    async def remove(id: ReplicaId):
        async with lock:
            reap()
            if child := live.get(id):
                await stop(child)
                reap()

    return app


def from_env() -> FastAPI:
    node = Node(name=os.environ["CLUSTER_NODE"], address=os.environ["CLUSTER_NODE_IP"],
                agent_port=int(os.environ.get("CLUSTER_AGENT_PORT", "8200")),
                replica_port=int(os.environ.get("CLUSTER_REPLICA_PORT", "8300")),
                capacity=int(os.environ.get("CLUSTER_CAPACITY", "4")))
    return create_app(node, secret("CLUSTER_INTERNAL_TOKEN"))
