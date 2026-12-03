"""Gateway route/settings config: Kafka topics/partitions, queue bounds."""

from __future__ import annotations

import math
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Tuple


@dataclass(frozen=True, slots=True)
class KafkaRoutes:
    topic_by_zone: Dict[str, str]
    partitions: List[Tuple[str, int]]
    record_key_field: str = "equipment_id"
    start_offset: str = "latest"


@dataclass(frozen=True, slots=True)
class GatewaySettings:
    queue_maxsize: Optional[int] = None
    dedup_cap: int = 200000
    kafka: Optional[KafkaRoutes] = None
    mqtt_topic_filter: str = "fab/#"
    mqtt_qos: int = 1

    @staticmethod
    def derive_maxsize(queue_max_depth: int, fraction: float) -> int:
        try:
            depth = int(queue_max_depth)
            frac = float(fraction)
        except (TypeError, ValueError):
            raise ValueError("queue_max_depth and fraction must be numeric")
        if depth < 1:
            raise ValueError("queue_max_depth must be >= 1")
        if not (0 < frac <= 1):
            raise ValueError("fraction must satisfy 0 < fraction <= 1")
        return max(1, math.floor(depth * frac))


def load_gateway_routes(sender_config_path: str) -> KafkaRoutes:
    """Derive Kafka routes from sender-config.yaml transports + equipment.

    One topic per Kafka-served zone: ``fab.telemetry.{zone_lower}`` (15 with
    the current sender catalog). Partitions are an explicit 45-entry
    ``(topic, partition)`` assign list — provisioning default of 3 per topic
    (matches the 15x3 layout in the comms doc), no ``subscribe()`` anywhere.
    """
    import yaml

    with open(sender_config_path, encoding="utf-8") as handle:
        cfg = yaml.safe_load(handle)

    equipment = cfg.get("equipment", {}) or {}
    zones = set()
    for spec in equipment.values():
        if not isinstance(spec, dict):
            continue
        if spec.get("protocol") != "Kafka":
            continue
        for zone in spec.get("zones", []) or []:
            zones.add(str(zone))

    topic_by_zone = {zone: f"fab.telemetry.{zone.lower()}" for zone in zones}
    topics = sorted(topic_by_zone.values())
    # Provisioning default: 3 partitions per topic -> 15 * 3 = 45 entries.
    partitions = [(topic, part) for part in range(3) for topic in topics]
    return KafkaRoutes(
        topic_by_zone=topic_by_zone,
        partitions=partitions,
        record_key_field="equipment_id",
        start_offset="latest",
    )
