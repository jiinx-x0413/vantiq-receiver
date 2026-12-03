"""5번 수신 프로그램 composition root (2차 시험).

구 relay의 합성 데이터 생성·product 전송 펌프를 제거하고,
수신 경로(gateway_ingest Kafka/MQTT/REST: 시험1은 1번, 시험2는 3번 브로커로 절체)와
receiver2 서비스(시험1 묶기·판단 / 시험2 ①② 해석) + 영속 계층
(postgres/cassandra 중 DATABASE 선택)만 엮는다.

- .env는 경로·비밀·포트만, 수치는 configs/receiver2.json (config-driven 유지)
- 서비스 객체가 비즈니스 로직을 구현한다 (composition은 배선만)
"""

from __future__ import annotations

import json
import logging
from pathlib import Path
from typing import Any, Optional

log = logging.getLogger("receiver.composition")

_composition: Optional["ReceiverComposition"] = None


class ReceiverComposition:
    def __init__(self, results_dir: str = "./results") -> None:
        from app.services.receiver2.control import RunControl

        self.control = RunControl(results_dir=results_dir)
        self.receiver = None  # run start 시 (run_id, test)로 생성
        self.gateway_ingress = None
        self.vantiq_ingress = None

    async def startup(self) -> None:
        log.info("receiver startup: ingest lanes attach here")

    async def shutdown(self) -> None:
        if self.receiver is not None:
            self.receiver.stop()

    # -- run 제어에서 호출 --
    def open_run(self, run_id: str, test: int) -> Any:
        from app.services.receiver2.service import ReceiverService

        results = "./results"
        self.receiver = ReceiverService(results, run_id, test)
        self.receiver.start()
        return self.receiver

    def latest(self, limit: int = 100) -> dict:
        if self.receiver is None:
            return {"latest": {}}
        snap = self.receiver.snapshot()
        return {"latest": dict(list(snap.items())[:limit])}

    def stats(self) -> dict:
        if self.receiver is None:
            return {"run": None, "totals": {}}
        return {"run": self.receiver.run_id,
                "test": self.receiver.test,
                "totals": self.receiver.counters.totals()}


def get_composition() -> ReceiverComposition:
    global _composition
    if _composition is None:
        _composition = ReceiverComposition()
    return _composition


def reset_composition() -> None:
    global _composition
    _composition = None
