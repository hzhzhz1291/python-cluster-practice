import json
from pathlib import Path

from pydantic import BaseModel, Field, model_validator

from cluster.model import Launch, Node


class Settings(BaseModel):
    nodes: list[Node]
    baseline: int = Field(default=2, ge=1, le=32)
    maximum: int = Field(default=6, ge=1, le=32)
    launch: Launch = Field(default_factory=Launch)
    interval_s: float = Field(default=1, gt=0, le=10)
    down_after_checks: int = Field(default=2, ge=1, le=10)
    startup_grace_s: float = Field(default=5, gt=0, le=45)
    high_inflight: float = Field(default=3, gt=0)
    low_inflight: float = Field(default=0.5, ge=0)
    scale_up_s: float = Field(default=4, gt=0)
    scale_down_s: float = Field(default=15, gt=0)

    @model_validator(mode="after")
    def consistent(self):
        names = {node.name for node in self.nodes}
        addresses = {(node.address, node.agent_port) for node in self.nodes}
        if not self.nodes or len(names) != len(self.nodes) or len(addresses) != len(self.nodes):
            raise ValueError("Nodes must have unique names and agent addresses")
        if self.baseline > self.maximum or self.low_inflight >= self.high_inflight:
            raise ValueError("Inconsistent scale bounds or thresholds")
        return self


def load_settings(path: Path) -> Settings:
    return Settings.model_validate(json.loads(path.read_text(encoding="utf-8")))
