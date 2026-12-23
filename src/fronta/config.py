"""Typed configuration: parsed once from `FRONTA_*` environment variables, validated at startup."""

from __future__ import annotations

from pydantic import Field, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

KIB = 1024
MIB = 1024 * KIB


def _split(value: str | None) -> list[str]:
    return [] if value is None else [item.strip() for item in value.split(",") if item.strip()]


class Settings(BaseSettings):
    """Runtime settings. Durations are seconds; caps are UTF-8 bytes of the JSON encoding.

    `dsn` is checked when a client opens.
    """

    model_config = SettingsConfigDict(
        env_prefix="FRONTA_",
        extra="ignore",
        frozen=True,
        hide_input_in_errors=True,  # the DSN and the token are secrets
    )

    dsn: str | None = Field(
        None,
        min_length=1,
        repr=False,  # it can have a password
        description="PostgreSQL connection string or sqlite:///file",
    )

    # Liveness
    lease_s: float = Field(15.0, gt=0, allow_inf_nan=False)
    heartbeat_s: float = Field(5.0, gt=0, allow_inf_nan=False)
    reaper_interval_s: float = Field(3.0, gt=0, allow_inf_nan=False)
    grace_s: float = Field(30.0, ge=0, allow_inf_nan=False)
    kill_timeout_s: float = Field(5.0, gt=0, allow_inf_nan=False)

    # Attempts
    attempt_timeout_s: float = Field(3600.0, gt=0, allow_inf_nan=False)
    backoff_s: float = Field(
        1.0,
        ge=0,
        le=3600,
        description="Wait before the retry of a first attempt; it doubles with each further"
        " attempt, up to one hour.",
    )

    # Worker
    concurrency: int = Field(10, ge=1)
    pool_size: int = Field(4, ge=1)
    connect_timeout_s: float = Field(10.0, ge=1, allow_inf_nan=False)
    statement_timeout_s: float = Field(30.0, ge=0.001, allow_inf_nan=False)

    # Workflows
    workflow_concurrency: int = Field(4, ge=1)
    workflow_timeout_s: float = Field(30.0, gt=0, allow_inf_nan=False)

    # Retention
    retention_s: float = Field(7 * 86400.0, ge=0, allow_inf_nan=False)
    run_retention_s: float = Field(90 * 86400.0, ge=0, allow_inf_nan=False)
    purge_interval_s: float = Field(600.0, gt=0, allow_inf_nan=False)
    purge_batch: int = Field(1000, ge=1)
    stream_retention_s: float = Field(
        3600.0,
        ge=0,
        allow_inf_nan=False,
        description="The text of `ctx.stream` stays this long after the end of its task.",
    )

    # Caps
    payload_cap: int = Field(MIB, ge=KIB)
    result_cap: int = Field(MIB, ge=KIB)
    progress_cap: int = Field(64 * KIB, ge=64)
    error_cap: int = Field(64 * KIB, ge=KIB)
    stream_cap: int = Field(
        MIB, ge=64 * KIB, description="The newest text of `ctx.stream` that stays for each task."
    )
    run_state_cap: int = Field(64 * KIB, ge=64)
    list_page_size: int = Field(50, ge=1)
    list_page_max: int = Field(200, ge=1)

    # Server
    server_host: str = "127.0.0.1"
    server_port: int = Field(8000, ge=1, le=65535)
    # An empty secret is a misconfiguration.
    server_token: str | None = Field(None, min_length=1, repr=False)
    server_allowed_hosts: str | None = Field(
        None,
        description="Comma-separated Host header values (host or host:port; `host:*` for any"
        " port) the MCP endpoint accepts in addition to loopback, e.g. behind a reverse proxy.",
    )
    server_allowed_origins: str | None = Field(
        None,
        description="Comma-separated Origin header values (scheme://host[:port]) the MCP"
        " endpoint accepts in addition to loopback.",
    )

    # Sandbox
    runsc_path: str = Field("runsc", min_length=1, description="The program of gVisor.")

    @property
    def renew_timeout_s(self) -> float:
        """End-to-end budget of one lease renewal: pool wait, statement and commit.

        Half of the slack between a heartbeat and the lease end, so a renewal that hits its budget
        can be retried at least once before the lease expires; never longer than a statement.
        """
        return min(self.statement_timeout_s, max(0.05, (self.lease_s - self.heartbeat_s) / 2))

    @property
    def start_window_s(self) -> float:
        """The age of a lease up to which its task may start.

        The rest of the lease covers one regular renewal: half a heartbeat until the renewal loop
        runs, the limit of the renewal, and the margin of `Attempt.stop_at`.
        """
        return self.lease_s - 0.75 * self.heartbeat_s - self.renew_timeout_s

    def allowed_hosts(self) -> list[str]:
        return _split(self.server_allowed_hosts)

    def allowed_origins(self) -> list[str]:
        return _split(self.server_allowed_origins)

    @model_validator(mode="after")
    def _check_relations(self) -> Settings:
        if self.heartbeat_s * 2 > self.lease_s:
            msg = (
                f"heartbeat_s ({self.heartbeat_s}) must be at most half of lease_s"
                f" ({self.lease_s}) so a failed renewal can be retried before the lease ends"
            )
            raise ValueError(msg)
        least = 0.75 * self.heartbeat_s + 2 * self.renew_timeout_s
        if self.lease_s < least:  # `start_window_s` would be shorter than one renewal may take
            msg = (
                f"lease_s ({self.lease_s}) must be at least {least:g} with this heartbeat_s"
                f" ({self.heartbeat_s}): a shorter lease leaves no time to claim and start a task"
            )
            raise ValueError(msg)
        if self.list_page_size > self.list_page_max:
            msg = "list_page_size must not exceed list_page_max"
            raise ValueError(msg)
        return self
