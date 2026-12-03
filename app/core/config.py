"""Runtime configuration (Agent 1).

`.env` holds ONLY paths/secrets/ports; numerics live in
`configs/transport.json` (Agent 3 `TransportTuning`).

Fail fast: `Settings.load()` raises on a missing required pointer
(`PRODUCT_INGEST_URL`, `SCHEMA_PATH`, `TRANSPORT_CONFIG_PATH`) or on an
unreadable file. Field names are lowercase; pydantic-settings matches env
names case-insensitively, so `port` reads `PORT`, etc.
"""

from __future__ import annotations

import os
from typing import Literal, Optional

from pydantic_settings import BaseSettings, SettingsConfigDict

# Repo root (parent of app/): relative pointers anchor here so the server
# behaves identically regardless of the caller's working directory.
_PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(
    os.path.abspath(__file__))))


def anchor_path(path: str) -> str:
    """Resolve a config pointer: absolute stays, relative anchors to repo root."""
    if not path:
        return path
    if os.path.isabs(path):
        return path
    return os.path.normpath(os.path.join(_PROJECT_ROOT, path))


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env", env_file_encoding="utf-8", extra="ignore"
    )

    port: int = 8001
    data_source: Literal["generate", "gateway"] = "generate"  # $DATA_SOURCE
    gateway_config_path: str = "./configs/sender-config.yaml"  # $GATEWAY_CONFIG_PATH
    kafka_bootstrap_servers: str = "localhost:9092"  # $KAFKA_BOOTSTRAP_SERVERS
    kafka_client: Literal["auto", "confluent", "kafka-python"] = "kafka-python"  # $KAFKA_CLIENT
    kafka_consume_batch_size: int = 1000  # $KAFKA_CONSUME_BATCH_SIZE
    kafka_poll_timeout_s: float = 0.5  # $KAFKA_POLL_TIMEOUT_S
    mqtt_broker_url: str = "localhost:1883"  # $MQTT_BROKER_URL
    vantiq_enabled: bool = False  # $VANTIQ_ENABLED (1->3->5 pipeline)
    vantiq_kafka_bootstrap_servers: str = "localhost:9092"  # $VANTIQ_KAFKA_BOOTSTRAP_SERVERS
    vantiq_kafka_client: Literal["auto", "confluent", "kafka-python"] = "kafka-python"  # $VANTIQ_KAFKA_CLIENT
    vantiq_kafka_consume_batch_size: int = 1000  # $VANTIQ_KAFKA_CONSUME_BATCH_SIZE
    vantiq_kafka_poll_timeout_s: float = 0.5  # $VANTIQ_KAFKA_POLL_TIMEOUT_S
    vantiq_mqtt_broker_url: str = "localhost:1883"  # $VANTIQ_MQTT_BROKER_URL
    vantiq_rest_port: int = 0  # $VANTIQ_REST_PORT (0 = disabled)
    vantiq_events_url: Optional[str] = None  # $VANTIQ_EVENTS_URL (sim /api/events)
    vantiq_startup_timeout_s: float = 120.0  # $VANTIQ_STARTUP_TIMEOUT_S
    gateway_startup_timeout_s: float = 120.0  # $GATEWAY_STARTUP_TIMEOUT_S
    gateway_log_sample_every: int = 1  # $GATEWAY_LOG_SAMPLE_EVERY
    schema_path: str  # $SCHEMA_PATH (required)
    generation_yaml_path: str  # $GENERATION_YAML_PATH (required)
    rules_path: Optional[str] = None  # $RULES_PATH (optional)
    event_policies_path: Optional[str] = None  # $EVENT_POLICIES_PATH (optional)
    transport_config_path: str  # $TRANSPORT_CONFIG_PATH (required)
    product_ingest_url: str  # $PRODUCT_INGEST_URL (required)
    events_url: Optional[str] = None  # $PRODUCT_EVENTS_URL (optional)
    isaacsim_api_token: str = ""  # $ISAACSIM_API_TOKEN (optional Bearer token)
    epoch_file: str = "./data/.epoch"  # $EPOCH_FILE
    log_level: str = "INFO"  # $LOG_LEVEL
    measurement_enabled: bool = False  # $MEASUREMENT_ENABLED
    # Trace sampling: 1 keeps every per-message row, N keeps ~1/N.
    # Counters and agg histograms stay full-fidelity regardless.
    measurement_sample_ratio: int = 100  # $MEASUREMENT_SAMPLE_RATIO
    postgres_config_path: Optional[str] = None  # $POSTGRES_CONFIG_PATH
    # Common storage switch: 0 skips DB logic entirely regardless of
    # DATABASE below; 1 follows the selected backend's flow.
    database_enabled: bool = False  # $DATABASE_ENABLED (default off)
    # Storage backend selection: "postgres" (default, legacy behavior) or
    # "cassandra". Only the selected backend is constructed + initialized.
    database: Literal["postgres", "cassandra"] = "postgres"  # $DATABASE
    cassandra_config_path: Optional[str] = None  # $CASSANDRA_CONFIG_PATH
    host_id: str = ""  # $HOST_ID (measurement run directory + record field)
    measurement_out_dir: Optional[str] = None  # $MEASUREMENT_OUT_DIR

    @classmethod
    def load(cls) -> "Settings":
        """Read env (+`.env`), validate, and fail fast on bad pointers."""
        from pydantic import ValidationError

        try:
            settings = cls()
        except ValidationError as exc:
            raise RuntimeError(
                f"invalid/missing required configuration: {exc}"
            ) from exc
        if not settings.product_ingest_url or not settings.product_ingest_url.strip():
            raise ValueError("PRODUCT_INGEST_URL must not be empty")
        # Gateway lane subscribes to BOTH brokers every run, so both
        # addresses are always required (single-protocol selection was
        # removed: the lane is mixed, per-point protocol attributes).
        if not settings.kafka_bootstrap_servers or not settings.kafka_bootstrap_servers.strip():
            raise ValueError("KAFKA_BOOTSTRAP_SERVERS must not be empty")
        if not settings.mqtt_broker_url or not settings.mqtt_broker_url.strip():
            raise ValueError("MQTT_BROKER_URL must not be empty")
        if settings.vantiq_enabled:
            if (not settings.vantiq_kafka_bootstrap_servers
                    or not settings.vantiq_kafka_bootstrap_servers.strip()):
                raise ValueError(
                    "VANTIQ_KAFKA_BOOTSTRAP_SERVERS must not be empty")
            if (not settings.vantiq_mqtt_broker_url
                    or not settings.vantiq_mqtt_broker_url.strip()):
                raise ValueError(
                    "VANTIQ_MQTT_BROKER_URL must not be empty")
            if (not isinstance(settings.vantiq_startup_timeout_s,
                               (int, float))
                    or isinstance(settings.vantiq_startup_timeout_s, bool)
                    or settings.vantiq_startup_timeout_s <= 0):
                raise ValueError(
                    "VANTIQ_STARTUP_TIMEOUT_S must be a number > 0")
            if (isinstance(settings.vantiq_rest_port, bool)
                    or not isinstance(settings.vantiq_rest_port, int)
                    or not 0 <= settings.vantiq_rest_port <= 65535):
                raise ValueError(
                    "VANTIQ_REST_PORT must be an int in 0..65535")
            gateway_path = anchor_path(settings.gateway_config_path)
            if (not gateway_path or not os.path.isfile(gateway_path)
                    or not os.access(gateway_path, os.R_OK)):
                raise FileNotFoundError(
                    f"GATEWAY_CONFIG_PATH points to an unreadable file: "
                    f"{gateway_path!r} (required for vantiq routes)"
                )
        if not isinstance(settings.gateway_startup_timeout_s, (int, float)) or isinstance(
                settings.gateway_startup_timeout_s, bool) or settings.gateway_startup_timeout_s <= 0:
            raise ValueError("GATEWAY_STARTUP_TIMEOUT_S must be a number > 0")
        if (isinstance(settings.gateway_log_sample_every, bool)
                or not isinstance(settings.gateway_log_sample_every, int)
                or settings.gateway_log_sample_every < 1):
            raise ValueError("GATEWAY_LOG_SAMPLE_EVERY must be an int >= 1")
        if (isinstance(settings.measurement_sample_ratio, bool)
                or not isinstance(settings.measurement_sample_ratio, int)
                or settings.measurement_sample_ratio < 1):
            raise ValueError("MEASUREMENT_SAMPLE_RATIO must be an int >= 1")
        if (isinstance(settings.kafka_consume_batch_size, bool)
                or not isinstance(settings.kafka_consume_batch_size, int)
                or not 1 <= settings.kafka_consume_batch_size <= 100000):
            raise ValueError("KAFKA_CONSUME_BATCH_SIZE must be an int in 1..100000")
        if (isinstance(settings.kafka_poll_timeout_s, bool)
                or not isinstance(settings.kafka_poll_timeout_s, (int, float))
                or not 0 < float(settings.kafka_poll_timeout_s) <= 60):
            raise ValueError("KAFKA_POLL_TIMEOUT_S must be a number in (0, 60]")
        anchored = {
            "SCHEMA_PATH": anchor_path(settings.schema_path),
            "GENERATION_YAML_PATH": anchor_path(
                settings.generation_yaml_path),
            "TRANSPORT_CONFIG_PATH": anchor_path(settings.transport_config_path),
        }
        if settings.rules_path:
            anchored["RULES_PATH"] = anchor_path(settings.rules_path)
        for label, path in anchored.items():
            if not path or not os.path.isfile(path) or not os.access(path, os.R_OK):
                raise FileNotFoundError(
                    f"{label} points to an unreadable file: {path!r}"
                )
        if settings.event_policies_path:
            anchored_dir = anchor_path(settings.event_policies_path)
            if not os.path.isdir(anchored_dir) or not os.access(
                    anchored_dir, os.R_OK):
                raise FileNotFoundError(
                    f"EVENT_POLICIES_PATH points to an unreadable "
                    f"directory: {anchored_dir!r}"
                )
            settings.event_policies_path = anchored_dir
        settings.schema_path = anchored["SCHEMA_PATH"]
        settings.generation_yaml_path = anchored["GENERATION_YAML_PATH"]
        settings.transport_config_path = anchored["TRANSPORT_CONFIG_PATH"]
        if "RULES_PATH" in anchored:
            settings.rules_path = anchored["RULES_PATH"]
        if settings.postgres_config_path:
            settings.postgres_config_path = anchor_path(
                settings.postgres_config_path)
        if settings.cassandra_config_path:
            settings.cassandra_config_path = anchor_path(
                settings.cassandra_config_path)
        if settings.data_source == "gateway":
            gateway_path = anchor_path(settings.gateway_config_path)
            if (not gateway_path or not os.path.isfile(gateway_path)
                    or not os.access(gateway_path, os.R_OK)):
                raise FileNotFoundError(
                    f"GATEWAY_CONFIG_PATH points to an unreadable file: "
                    f"{gateway_path!r}"
                )
            settings.gateway_config_path = gateway_path
        return settings
