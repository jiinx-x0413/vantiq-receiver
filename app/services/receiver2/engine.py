"""試験1判断エンジン: 参照Bucket+RefJudgeをそのまま使う薄いラッパー.

仕様書 5節・5.6節・付録Aどおり:
- 到着順に Bucket.feed 1回だけ (単一処理順)
- 閉じた束は RefJudge.bundle, 1秒tickは RefJudge.tick
- 状態・booleanは Bucket経由で RefJudge.immediate (5.5)
- catalog依存は BodyのEquipmentTypeで代替する軽量スタブ
  (receiverに1次mock-senderを持ち込まないため)
"""
from __future__ import annotations

import sys
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Callable

_REPO_ROOT = Path(__file__).resolve().parents[3]


def _ensure_reference_path() -> None:
    # reference/catalog2.py の RULES=.../receiver2/rules2 誤りを
    # リポジトリ直下 rules2 に向け直す。参照ファイル自体は改変しない。
    try:
        from app.services.receiver2.reference import catalog2 as _c
        _rules = _REPO_ROOT / "rules2"
        if _rules.is_dir():
            _c.RULES = _rules
            try:
                _c.table.cache_clear()
            except Exception:
                pass
        # catalog() が1次ファイルを要求する問題を回避する軽量スタブ.
        _orig_catalog = _c.catalog

        def _stub_catalog():
            try:
                return _orig_catalog()
            except Exception:
                return _StubCatalog()

        _c.catalog = _stub_catalog
        try:
            from app.services.receiver2.reference import refjudge as _r
            _r.catalog = _stub_catalog
        except Exception:
            pass
    except Exception:
        pass


class _StubCatalog:
    """Body.EquipmentTypeだけで動く最小カタログ."""

    def __init__(self) -> None:
        self.units: dict[str, Any] = {}
        self._widths: dict[str, Any] = {}

    def ensure(self, unit: str, etype: str = "") -> None:
        if unit not in self.units:
            self.units[unit] = SimpleNamespace(equipment_type=etype or "unknown")

    def for_unit(self, unit: str) -> dict:
        from collections import defaultdict
        from types import SimpleNamespace
        return defaultdict(lambda: SimpleNamespace(width=0.0))

    def route(self, unit: str) -> dict:
        return {"protocol": "Kafka"}


_STUB = _StubCatalog()


def _stub_catalog_singleton():
    return _STUB


class Test1Engine:
    """Bucket + RefJudge の直結. スレッド想定は外部の単一処理部."""

    def __init__(
        self,
        run_id: str,
        t0_iso: str,
        t_end_iso: str | None = None,
        on_bundle: Callable[[dict], None] | None = None,
        on_event: Callable[[dict], None] | None = None,
    ) -> None:
        _ensure_reference_path()
        # スタブを両モジュールに注入 (実カタログが読めない環境でも動く)
        try:
            from app.services.receiver2.reference import catalog2 as _c
            from app.services.receiver2.reference import refjudge as _r
            _c.catalog = _stub_catalog_singleton
            _r.catalog = _stub_catalog_singleton
        except Exception:
            pass
        from app.services.receiver2.reference.bucket import Bucket
        from app.services.receiver2.reference.messages2 import epoch_ms
        from app.services.receiver2.reference.refjudge import RefJudge

        self._epoch_ms = epoch_ms
        self.judge = RefJudge(run_id, "pc5", on_event=on_event)
        self.bucket = Bucket(
            run_id, t0_iso, judge=self.judge,
            on_bundle=on_bundle, t_end=t_end_iso,
        )

    def feed_envelope(self, envelope: dict, arrival_ms: int | None = None) -> str:
        """signalsファイル行 {Headers, Body, ArrivedAtOffsetMs?} を1件処理.
        戻り値: 'ok' | 'other-run' | 'duplicate' (Bucketが数える重複もok扱い)
        """
        body = envelope.get("Body", envelope)
        unit = body.get("EquipmentId", "")
        _STUB.ensure(unit, body.get("EquipmentType", ""))
        headers = envelope.get("Headers") or {}
        if "run-id" not in headers and "X-Run-Id" not in headers:
            headers = dict(headers)
            headers["run-id"] = self.bucket.run_id
        message = {"Headers": headers, "Body": body}
        if "ArrivedAtOffsetMs" in envelope:
            message["ArrivedAtOffsetMs"] = envelope["ArrivedAtOffsetMs"]
        now = arrival_ms
        if now is None:
            if "ArrivedAtOffsetMs" in envelope:
                now = self.bucket.t0 + int(envelope["ArrivedAtOffsetMs"])
            else:
                try:
                    from app.services.receiver2.reference.messages2 import epoch_ms
                    node = body.get("Node", {})
                    now = epoch_ms(node.get("SourceTimestamp"))
                except Exception:
                    now = self.bucket.clock
        dup_before = self.bucket.duplicates
        try:
            self.bucket.feed(message, now)
        except ValueError as exc:
            if "RunId" in str(exc):
                return "other-run"
            raise
        return "ok"

    def tick(self, now_ms: int) -> None:
        self.bucket.tick(now_ms)

    def finish(self, now_ms: int | None = None) -> None:
        self.bucket.finish(now_ms)

    @property
    def duplicates(self) -> int:
        return self.bucket.duplicates

    @property
    def late(self) -> int:
        return self.bucket.total_late
