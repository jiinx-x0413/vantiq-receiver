"""시험 제어 상태 기계 (11.1절).

127.0.0.1:8090에서 시작·종료 알림을 받는다. 바깥에 열지 않는다.
- POST /run/start → RESULTS_DIR2/<RunId> 생성·run.json 저장, 묶음·판단 초기화,
  Kafka 끝-offset 직접할당 + MQTT 구독확인 + REST 대기 후 Ready.
  진행 중이면 409, plan_hash 불일치면 422 PlanHashMismatch.
- POST /run/end → 5초 무수신까지 수신 후 종료 처리(5.6 9·10단계) + DB flush,
  본문+집계를 run.json에 추가, {"Totals": ...} 응답.
- GET /status → {"RunId", "State", "Received", "QueueLength", "Events"}.
State: Idle | Starting | Running | Ending.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path


@dataclass
class RunControl:
    results_dir: str | Path
    plan_hash: str = ""
    run_id: str = ""
    state: str = "Idle"
    manifest: dict = field(default_factory=dict)

    def start(self, body: dict) -> dict:
        if self.state in ("Starting", "Running", "Ending"):
            return {"error": "Conflict", "status": 409}
        if self.plan_hash and body.get("PlanHash") != self.plan_hash:
            return {"error": "PlanHashMismatch", "status": 422}
        self.run_id = body.get("RunId", "")
        self.manifest = dict(body)
        run_dir = Path(self.results_dir) / self.run_id
        run_dir.mkdir(parents=True, exist_ok=True)
        (run_dir / "run.json").write_text(
            __import__("json").dumps(body, ensure_ascii=False, indent=2),
            encoding="utf-8")
        self.state = "Running"
        # TODO: Kafka 끝-offset 조회 후 직접 할당, MQTT SUBACK, REST 대기
        # 완료 후 Ready. 30초 내 Ready 없으면 시험 시작 안 함 (11.1절).
        return {"Ready": True, "status": 200}

    def end(self, body: dict, totals: dict) -> dict:
        self.state = "Ending"
        try:
            # TODO: 5초 무수신 대기 → 남은 타이머 → 열린 묶음 end 닫힘 → DB flush
            run_dir = Path(self.results_dir) / self.run_id
            record = {**self.manifest, **body, "Totals": totals}
            (run_dir / "run.json").write_text(
                __import__("json").dumps(record, ensure_ascii=False, indent=2),
                encoding="utf-8")
            return {"Totals": totals, "status": 200}
        finally:
            # 기록 실패에도 회차가 Ending에 갇히지 않게 한다.
            self.state = "Idle"

    def status(self, received: int = 0, queue: int = 0, events: int = 0) -> dict:
        return {"RunId": self.run_id, "State": self.state,
                "Received": received, "QueueLength": queue, "Events": events}
