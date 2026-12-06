import socket
from typing import Self

from pydantic import Field, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(extra="ignore")

    mongo_url: str = "mongodb://mongo:27017/?replicaSet=rs0"
    mongo_db: str = "scheduler"
    worker_id: str = Field(default_factory=socket.gethostname)

    lease_seconds: float = 30.0
    heartbeat_seconds: float = 10.0
    backoff_base_seconds: float = 2.0
    backoff_cap_seconds: float = 300.0
    idle_poll_min_seconds: float = 0.2
    idle_poll_max_seconds: float = 1.0
    shutdown_grace_seconds: float = 20.0
    maintenance_seconds: float = 1.0

    seed_tenants: str = ""

    @model_validator(mode="after")
    def heartbeat_fits_in_lease(self) -> Self:
        if self.heartbeat_seconds >= self.lease_seconds:
            raise ValueError("HEARTBEAT_SECONDS must be smaller than LEASE_SECONDS")
        return self
