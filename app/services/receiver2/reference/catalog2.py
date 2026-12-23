"""1차 카탈로그·메시지 템플릿을 읽기 전용으로 재사용한다."""
import os
import sys
from dataclasses import dataclass
from functools import cache
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parent.parent
RULES = ROOT / "rules2"
PHASE1 = Path(os.environ.get("MOCKSENDER1_DIR", ROOT)).resolve()


@cache
def table(name):
    with (RULES / f"{name}.yaml").open(encoding="utf-8") as f:
        return yaml.load(f, Loader=getattr(yaml, "CSafeLoader", yaml.SafeLoader))


@dataclass(frozen=True)
class Signal:
    id: str
    period_ms: int | None
    unit: str
    dtype: str
    base: object
    width: float
    count: dict | None = None  # 정수 개수 신호: {max: n} 표본마다 0..n, {per_sample: n} 누적 증가


class Catalog:
    def __init__(self):
        if not (PHASE1 / "sender-config.yaml").is_file():
            raise FileNotFoundError("1차 mock-sender 폴더를 MOCKSENDER1_DIR로 지정하세요.")
        sys.path.insert(0, str(PHASE1))
        from mocksender import model
        self.model = model
        self.cfg = model.load_config(str(PHASE1 / "sender-config.yaml"))
        self.units = {u.equipment_id: u for u in model.catalog_units(str(PHASE1 / "equipment-catalog.yaml"))}
        self.signals = {}
        self.raw = {}
        values = table("values2")
        model = table("model2")
        strings = model.get("strings", {})
        defaults = values["defaults"]
        state = values["equipment_state"]
        for etype, eq in self.cfg["equipment"].items():
            raw = list(eq["signals"]) + [dict(id="equipment_state", profile="event", type="string",
                                               unit="enum", mock=state["base"], svid="", origin="state")]
            self.raw[etype] = {s["id"]: s for s in raw}
            signals = {}
            for s in raw:
                sid, v = s["id"], s["mock"]
                period = self.cfg["collection_profiles"][s["profile"]]["publish_ms"]
                width = 0
                if s["type"] == "float":
                    width = abs(v) * defaults["fraction"] or defaults["zero_width"]
                override = values["signals"].get(etype, {}).get(sid, {})
                if sid in strings.get(etype, {}):
                    override = dict(override, base=strings[etype][sid])
                modeled = model.get("types", {}).get(etype, {}).get("signals", {}).get(sid)
                if modeled is not None:
                    override = dict(override, noise=modeled.get("noise", 0))
                if sid == "equipment_state":
                    period = state["repeat_ms"]
                signals[sid] = Signal(sid, None if period == "event" else int(period), s["unit"],
                                      s["type"], override.get("base", v), override.get("noise", width),
                                      override.get("count"))
            self.signals[etype] = signals

    def for_unit(self, unit):
        return self.signals[self.units[unit].equipment_type]

    @cache
    def route(self, unit):
        return self.model.route_for(self.cfg, self.units[unit], "opcua_json")

    @cache
    def body_template(self, unit, sid):
        u = self.units[unit]
        raw = self.raw[u.equipment_type][sid]
        ctx = self.model.unit_context(self.cfg, u, "opcua_json", raw)
        return self.model.bc.render(self.cfg["dialects"]["opcua_json"]["template"],
                                    ctx, set(self.cfg["typed_placeholders"]))


@cache
def catalog():
    return Catalog()
