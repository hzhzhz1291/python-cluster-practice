from ipaddress import IPv4Address
from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field

Name = Annotated[str, Field(pattern=r"^[a-z][a-z0-9-]{0,31}$")]
ReplicaId = Annotated[str, Field(pattern=r"^[a-f0-9]{12}$")]


class Launch(BaseModel):
    model_config = ConfigDict(extra="forbid")
    work_ms: int = Field(default=250, ge=25, le=1000)


class Node(BaseModel):
    name: Name
    address: IPv4Address
    agent_port: int = Field(default=8200, ge=1024, le=65535)
    replica_port: int = Field(default=8300, ge=1024, le=65471)
    capacity: int = Field(default=4, ge=1, le=64)

    @property
    def agent_url(self) -> str:
        return f"http://{self.address}:{self.agent_port}"


class Replica(BaseModel):
    id: ReplicaId
    port: int
    started_at: float
    state: Literal["starting", "running", "stopped"]
    exit_code: int | None = None


class Inventory(BaseModel):
    node: Name
    running: list[Replica]
    stopped: list[Replica]


class Scale(BaseModel):
    model_config = ConfigDict(extra="forbid")
    replicas: int = Field(ge=1, le=32)
    automatic: bool = True
