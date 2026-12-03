"""설비별 원본 시각 버킷. 수신 시계의 tick과 송신 종료를 명시적으로 전달한다."""
from collections import defaultdict, deque
from dataclasses import dataclass, field
from threading import RLock

from .messages2 import epoch_ms, iso, run_header, stable_uuid

VERSION = "1.3.0"
# 중복 검출: 같은 MessageId 또는 같은 설비·신호·원본 시각을 수신 시계 최근 10초 안에 이미 받았으면 버린다.
# 송신 지연 한도 5초의 2배. 그보다 늦게 다시 온 메시지는 늦은 표본으로 분류된다.
DEDUP_WINDOW_MS = 10_000


@dataclass
class Equipment:
    etype: str
    zone: str
    start: int | None = None
    closed: int | None = None
    seq: int = 0
    arrived: int | None = None
    state: str = "UNKNOWN"
    state_time: int | None = None
    state_message: int | None = None
    samples: dict = field(default_factory=lambda: defaultdict(list))
    meta: dict = field(default_factory=dict)
    last: dict = field(default_factory=dict)
    immediate_ts: dict = field(default_factory=dict)
    late: list = field(default_factory=list)
    late_count: int = 0


def summarize(report, include_runtime=False):
    keys = ("RunId","EquipmentId","Seq","PeriodStart","PeriodEnd","State","SampleCount","LateCount","ClosedBy","BuiltAt")
    out = {k:report[k] for k in keys}
    out["LastValues"] = {s["SignalId"]:[s["Last"]["Value"], s["Last"]["SourceTimestamp"]] for s in report["Signals"]}
    if include_runtime:
        out["ProcessedAt"] = report["BuiltAt"]
    return out


class Bucket:
    """feed/tick/finish을 직렬화한다. 판정·사용자 콜백은 버킷 상태 잠금 밖에서 호출한다."""
    def __init__(self, run_id, t0, *, judge=None, on_bundle=None, on_change=None, on_late=None, t_end=None):
        self.run_id, self.judge = run_id, judge
        self.on_bundle, self.on_change, self.on_late = on_bundle, on_change, on_late
        self.t0 = epoch_ms(t0)
        self.next_tick = self.t0+1000
        self.t_end = None if t_end is None else epoch_ms(t_end)
        self.units, self.seen_ids, self.id_order = {}, {}, deque()
        self.duplicates = self.total_late = self.ignored_order = 0
        self.order_lock, self.state_lock = RLock(), RLock()
        self.finished = False
        self.clock = self.t0

    def _close(self, unit, eq, reason, now):
        start = eq.start
        if start is None:
            return None
        eq.seq += 1
        signals = []
        total = 0
        for sid in sorted(eq.meta):
            samples = sorted(eq.samples.get(sid, ()))
            if samples:
                offset, value = samples[-1]
                eq.last[sid] = (value, iso(start + offset))
            value, ts = eq.last[sid]
            engineering, dtype = eq.meta[sid]
            signals.append(dict(SignalId=sid, Unit=engineering, DataType=dtype,
                                Last=dict(Value=value, SourceTimestamp=ts, Carried=not samples), Samples=samples))
            total += len(samples)
        report = dict(Type="report",SchemaDialect="fab_report_v1",
                      MessageId=stable_uuid(f"bundle/{self.run_id}/{unit}/{eq.seq}/{start}"),
                      RunId=self.run_id,EquipmentId=unit,EquipmentType=eq.etype,ProcessZone=eq.zone,Seq=eq.seq,
                      PeriodMs=1000,PeriodStart=iso(start),PeriodEnd=iso(start+1000),State=eq.state,
                      StateTime=iso(eq.state_time) if eq.state_time is not None else None,
                      Signals=signals,SampleCount=total,LateCount=eq.late_count,Late=eq.late,
                      ClosedBy=reason,BuiltAt=iso(now))
        eq.start, eq.closed, eq.late, eq.late_count = None, start, [], 0
        eq.samples.clear()
        return report

    def _publish(self, report, now):
        if report is None:
            return
        if self.judge:
            self.judge.bundle(summarize(report), now)
        if self.on_bundle:
            self.on_bundle(report)

    def _tick_until(self, now):
        while self.next_tick <= now:
            tick = self.next_tick
            self.next_tick += 1000
            with self.state_lock:
                ready = [self._close(unit, eq, "idle", tick) for unit, eq in sorted(self.units.items())
                         if eq.start is not None and tick - eq.arrived >= 2000]
            for report in ready:
                self._publish(report, tick)
            if self.judge:
                self.judge.tick(tick, self.t_end)

    def _expire_ids(self, now):
        cut = now - DEDUP_WINDOW_MS
        q = self.id_order
        while q and q[0][0] < cut:
            _, old = q.popleft()
            if self.seen_ids.get(old, cut) < cut:
                del self.seen_ids[old]

    def tick(self, now):
        now = epoch_ms(now)
        with self.order_lock:
            if self.finished:
                return
            now = max(now, self.clock)  # 여러 수신 스레드의 도착 시각이 큐에서 조금 뒤바뀌면 직전 처리 시각을 쓴다
            self._tick_until(now)
            self.clock = now

    def feed(self, message, arrival=None):
        body = message["Body"]
        node = body["Node"]
        unit, mid, sid = body["EquipmentId"], body["MessageId"], node["SignalId"]
        src = epoch_ms(node["SourceTimestamp"])
        now = (self.t0+message["ArrivedAtOffsetMs"] if "ArrivedAtOffsetMs" in message else src) if arrival is None else epoch_ms(arrival)
        if run_header(message) != self.run_id:
            raise ValueError("RunId가 다른 메시지입니다.")
        if not all(isinstance(x, str) for x in (unit, mid, sid, body["EquipmentType"], body["ProcessZone"],
                                                node["EngineeringUnits"], node["DataType"])):
            raise ValueError("신호 메시지 문자열 필드를 확인하세요.")
        value = node["Value"]
        second = src - src%1000
        with self.order_lock:
            if self.finished:
                raise RuntimeError("종료된 버킷입니다.")
            now = max(now, self.clock)  # 같은 이유로 직전 처리 시각보다 앞선 도착 시각은 직전 처리 시각으로 본다
            if now >= self.next_tick:
                self._tick_until(now)
            self.clock = now
            with self.state_lock:
                self._expire_ids(now)
                sample_key = (unit, sid, src)
                if mid in self.seen_ids or sample_key in self.seen_ids:
                    self.duplicates += 1
                    return
                self.seen_ids[mid] = self.seen_ids[sample_key] = now
                self.id_order.append((now, mid))
                self.id_order.append((now, sample_key))
                eq = self.units.get(unit)
                if eq is None:
                    eq = self.units[unit] = Equipment(body["EquipmentType"],body["ProcessZone"])
                closed = None
                if eq.start is not None and now-eq.arrived >= 2000:
                    closed = self._close(unit, eq, "idle", now)
                elif eq.start is not None and second > eq.start:
                    closed = self._close(unit, eq, "next", now)
                eq.arrived = now
                cutoff = self.judge.gap_cutoff(unit) if self.judge else None
                late = ((eq.closed is not None and second <= eq.closed) or
                        (eq.start is not None and second < eq.start) or (cutoff is not None and src < cutoff))
                change = False
                if late:
                    entry = dict(SignalId=sid,SourceTimestamp=iso(src),Value=value)
                    eq.late_count += 1
                    self.total_late += 1
                    if len(eq.late) < 50:
                        eq.late.append(entry)
                else:
                    eq.start = second
                    if sid == "equipment_state":
                        if eq.state_message is None or src > eq.state_message:
                            if eq.state_time is None or eq.state != value:
                                eq.state, eq.state_time = value, src
                            eq.state_message = src
                            change = True
                        else:
                            self.ignored_order += 1
                    else:
                        eq.meta[sid] = node["EngineeringUnits"], node["DataType"]
                        eq.samples[sid].append([src-second, value])
                        if node["DataType"] == "boolean":
                            prev = eq.immediate_ts.get(sid)
                            if prev is None or src > prev:
                                eq.immediate_ts[sid] = src
                                change = True
                            else:
                                self.ignored_order += 1
            self._publish(closed, now)
            if late and self.on_late:
                self.on_late(unit, entry)
            if change:
                if self.judge:
                    self.judge.immediate(unit, sid, value, src, now)
                if self.on_change:
                    self.on_change(unit, sid, value, src, now)
            if self.judge:
                self.judge.arrival(unit, sid, src, now, can_clear=not late)

    def finish(self, now=None):
        with self.order_lock:
            if self.finished:
                return
            now = self.clock if now is None else epoch_ms(now)
            self.tick(now)
            with self.state_lock:
                ready = [self._close(u, e, "end", now) for u,e in sorted(self.units.items()) if e.start is not None]
                self.finished = True
            for report in ready:
                self._publish(report, now)
