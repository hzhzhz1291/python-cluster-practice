import asyncio
import os

from fastapi import FastAPI

app = FastAPI(docs_url=None, redoc_url=None, openapi_url=None)
replica_id = os.environ["CLUSTER_REPLICA_ID"]
node = os.environ["CLUSTER_NODE"]
delay = int(os.environ["CLUSTER_WORK_MS"])


@app.get("/health")
async def health():
    return {"id": replica_id, "status": "ok"}


@app.get("/work")
async def work():
    await asyncio.sleep(delay / 1000)
    return {"replica": replica_id, "node": node, "work_ms": delay}
