"""묶음 Last·상태 전이·수신 시계로 작동하는 오프라인 CEP 판정기."""
from bisect import insort
from collections import defaultdict, deque
from dataclasses import dataclass, field
from math import fsum, sqrt

from .catalog2 import catalog, table
from .messages2 import epoch_ms, iso

VERSION = "1.2.0"
# R-T1 확정 유예. 판정 시각(t0 + 120초)은 그대로 두고, 그보다 2초 뒤의 묶음 닫힘(PeriodEnd 기준)이나
# 1초 점검(판단하는 쪽 시계 기준)에서 확정한다. 그 사이에 늦게 처리된 상태 전이가 오면 이벤트 없이 끝난다.
CONFIRM_MS = 2000


@dataclass
class RuleState:
    consecutive: int = 0
    clear_start: int | None = None
    raised_at: int | None = None
    window: tuple = ()
    samples: deque = field(default_factory=deque)
    previous_condition: bool = False


@dataclass
class Join:
    rule: str
    cause: str
    members: frozenset
    start: int | None = None
    limit: int | None = None
    hits: dict = field(default_factory=dict)
    pending: list = field(default_factory=list)
    samples: deque = field(default_factory=lambda: deque(maxlen=2))
    activation_samples: list = field(default_factory=list)
    cause_end: int | None = None

    def reset(self, time):
        self.start = self.limit = None
        self.hits.clear()
        self.samples.clear()
        self.activation_samples.clear()
        self.pending = [x for x in self.pending if x[0] > time]


def threshold(value, condition):
    return value > condition["threshold"] if condition["op"] == "gt" else value < condition["threshold"]


class RefJudge:
    def __init__(self, run_id, judge="pc5", on_event=None):
        if judge not in ("pc5", "vantiq"):
            raise ValueError(judge)
        self.run_id, self.judge, self.on_event = run_id, judge, on_event
        self.rules = table("rules2")["rules"]
        self.defs = table("events2")["events"]
        self.alarms = {(s["type"], s["signal"]): s["alarm_value"] for s in self.defs["E-D2"]["signals"]}
        self.events, self.boundaries = [], []
        self.state, self.last_changes, self.grace, self.down, self.arrivals = {}, {}, {}, {}, {}
        self.states = defaultdict(RuleState)
        self.joins, self.by_member, self.stat_rules = {}, defaultdict(list), {}
        for rid, r in self.rules.items():
            if r["kind"] == "statistics":
                self.stat_rules[r["cause"]["type"]] = rid
            if r["kind"] != "cross":
                continue
            for row in table("relations")["facilities"]:
                if row["rule_input"] and row["type"] == r["cause"]["type"]:
                    join = Join(rid, row["id"], frozenset(row["members"]))
                    self.joins[row["id"]] = join
                    for member in row["members"]:
                        self.by_member[member].append(join)
        self.maint = self.rules["R-T2"]["suppress_state"]
        self.productive = self.rules["R-T4"]["return_state"]
        self.gap = self.rules["R-T3"]["gap_s"] * 1000

    def emit(self, event):
        self.events.append(event)
        if self.on_event:
            self.on_event(event)

    def _event(self, unit, rid, state, t, now, window, evidence, affected=(), reason="NORMAL", stat=0):
        conf = self.rules[rid]
        s = self.states[unit, rid]
        s.raised_at = t if state == "RAISED" else None
        s.window = window
        ids = sorted(affected)
        params = dict(unit=unit, n=len(ids), stat=stat, minutes=self.rules["R-T1"]["hold_s"]/60,
                      seconds=self.rules["R-T3"]["gap_s"])
        raised = state == "RAISED"
        msg = conf["text" if raised else "clear_text"].format(**params)
        actions = [dict(Code=code, Text=", ".join(ids) if code == "SHOW_AFFECTED" else msg)
                   for code in conf["raised" if raised else "cleared"]]
        self.emit(dict(Type="judge_event", SchemaDialect="fab_judge_event_v1",
                       EventId=f"{self.run_id}/{rid}/{unit}/{state}/{t}", RunId=self.run_id,
                       RuleId=rid, RuleKind=conf["kind"], State=state, Reason=reason, Severity=conf["severity"],
                       CauseEquipmentId=unit, CauseEquipmentType=catalog().units[unit].equipment_type,
                       AffectedEquipmentIds=ids, WindowStart=iso(window[0]), WindowEnd=iso(window[1]),
                       DecidingTime=iso(t), DetectedAt=iso(now), Judge=self.judge, Action=actions, Evidence=evidence))
        if not raised:
            s.consecutive, s.clear_start = 0, None
            if unit in self.joins and self.joins[unit].rule == rid:
                self.joins[unit].reset(t)

    def _defined(self, unit, sid, old, new, src, now):
        etype = catalog().units[unit].equipment_type
        if sid == self.defs["E-D1"]["signal"]:
            kind, spec = "E-D1", self.defs["E-D1"]
        else:
            kind = "E-D2"
            spec = self.defs[kind]["alarm" if new == self.alarms[etype, sid] else "normal"]
        text = spec["text"].format(unit=unit, signal=sid, value=new)
        self.emit(dict(Type="defined_event", SchemaDialect="fab_defined_event_v1",
                       EventId=f"{self.run_id}/{kind}/{unit}/{sid}/{src}", RunId=self.run_id,
                       EventKind=kind, Severity=spec["severity"], EquipmentId=unit, EquipmentType=etype,
                       SignalId=sid, Value=new, PrevValue=old, SourceTimestamp=iso(src), DetectedAt=iso(now),
                       Judge=self.judge, Action=[dict(Code=c, Text=text) for c in spec["actions"]]))

    def immediate(self, unit, sid, value, src, now):
        etype = catalog().units[unit].equipment_type
        is_state = sid == self.defs["E-D1"]["signal"]
        if not is_state and (etype, sid) not in self.alarms:
            return
        old = self.last_changes.get((unit, sid))
        if old is not None and old[0] >= src:
            return
        self.last_changes[unit, sid] = src, value
        if old is not None and old[1] == value:
            return
        if old is not None:
            self._defined(unit, sid, old[1], value, src, now)
        if not is_state:
            return
        self._down_timer(unit, src, now)
        self.state[unit] = value
        if value == self.maint:
            self.grace.pop(unit, None)
            self.down.pop(unit, None)
            for (u, rid), rs in list(self.states.items()):
                if u != unit:
                    continue
                if rs.raised_at is not None:
                    hits = self.joins[unit].hits if rid.startswith("R-X") else ()
                    self._event(unit, rid, "CLEARED", src, now, rs.window, {"TransitionTime":iso(src)},
                                hits, reason=self.rules["R-T2"]["clear_reason"])
                rs.consecutive, rs.clear_start, rs.previous_condition = 0, None, False
                rs.samples.clear()
            if unit in self.joins:
                self.joins[unit].reset(src)
            return
        t1 = self.rules["R-T1"]
        if old is None:
            return
        if old[1] == t1["to"]:
            rs = self.states[unit, "R-T1"]
            if rs.raised_at is not None:
                self._event(unit, "R-T1", "CLEARED", src, now, rs.window, {"TransitionTime":iso(src)})
            self.down.pop(unit, None)
        if old[1] == t1["from"] and value == t1["to"]:
            self.down[unit] = src
        if value == self.productive:
            self.grace[unit] = (src, src+self.rules["R-T4"]["grace_s"]*1000)
            for (u, _), rs in self.states.items():
                if u == unit:
                    rs.samples.clear()
                    rs.consecutive, rs.previous_condition = 0, False
            if unit in self.joins:
                j = self.joins[unit]
                if self.states[unit, j.rule].raised_at is None:
                    j.reset(src)

    def in_grace(self, unit, t):
        span = self.grace.get(unit)
        return span is not None and span[0] < t <= span[1]

    def _down_timer(self, unit, logical, now):
        if unit not in self.down:
            return
        start = self.down[unit]
        conf = self.rules["R-T1"]
        due = start + conf["hold_s"]*1000
        if logical >= due and self.states[unit, "R-T1"].raised_at is None:
            if self.state.get(unit) == conf["to"] and not self.in_grace(unit, due):
                self._event(unit, "R-T1", "RAISED", due, now, (start, due),
                            dict(FromState=conf["from"], ToState=conf["to"], TransitionTime=iso(start),
                                 HoldSeconds=conf["hold_s"]))

    def gap_cutoff(self, unit):
        rs = self.states.get((unit, "R-T3"))
        return rs.raised_at if rs else None

    def arrival(self, unit, sid, src, now, *, can_clear=True):
        previous = self.arrivals.get(unit)
        latest, latest_sid = (previous[:2] if previous and previous[0] > src else (src, sid))
        self.arrivals[unit] = (latest, latest_sid, now)
        cutoff = self.gap_cutoff(unit)
        if can_clear and cutoff is not None and src >= cutoff:
            rs = self.states[unit, "R-T3"]
            self._event(unit, "R-T3", "CLEARED", src, now, rs.window, {"ResumeTime":iso(src)})

    def tick(self, now, t_end=None):
        if t_end is not None and now > t_end:
            return  # 송신 계획의 마지막 원본 시각(TEnd) 뒤에는 R-T1 확정과 R-T3 판단을 하지 않는다
        for unit in tuple(self.down):
            # 메시지가 흐르는 설비는 묶음 닫힘에서만 판정한다. 1초 점검은 마지막 도착에서 2초 이상 조용한 설비만.
            seen = self.arrivals.get(unit)
            if seen is None or now - seen[2] >= CONFIRM_MS:
                self._down_timer(unit, now - CONFIRM_MS, now)
        for unit, (src, sid, arrived) in self.arrivals.items():
            due = src + self.gap
            if now-arrived < self.gap or (t_end is not None and due > t_end):
                continue
            if self.state.get(unit) == self.maint or self.in_grace(unit, now) or self.gap_cutoff(unit) is not None:
                continue
            self._event(unit, "R-T3", "RAISED", due, now, (src, due),
                        dict(LastSignalId=sid, LastSourceTimestamp=iso(src), LastArrival=iso(arrived),
                             GapSeconds=self.rules["R-T3"]["gap_s"]))

    def _clear(self, unit, rid, condition, end, now, window, affected=()):
        rs = self.states[unit, rid]
        if rs.raised_at is None or condition:
            rs.clear_start = None
            return
        if rs.clear_start is None:
            rs.clear_start = end
        hold = self.rules[rid]["clear_hold_s"]
        due = rs.clear_start + hold*1000
        if end >= due:
            self._event(unit, rid, "CLEARED", due, now, window,
                        dict(ClearStart=iso(rs.clear_start), HoldSeconds=hold), affected)

    def _statistics(self, rid, unit, end, now, last, grace):
        r = self.rules[rid]
        sid = r["cause"]["signal"]
        if sid not in last or grace:
            return
        val = last[sid][0]
        rs = self.states[unit, rid]
        rs.samples.append((end, val))
        n = r["window_count"]
        if len(rs.samples) > n:
            rs.samples.popleft()
        if len(rs.samples) < n:
            rs.consecutive = 0
            return
        values = [x for _, x in rs.samples]
        mean = fsum(values)/n
        diff = val-mean if r["statistic"] == "last_minus_mean" else sqrt(fsum((x-mean)**2 for x in values)/n)
        condition = diff > r["threshold"]
        window = (rs.samples[0][0]-1000, end)
        if condition != rs.previous_condition:
            width = catalog().for_unit(unit)[sid].width
            margin = abs(diff-r["threshold"])
            if margin < 3*width:
                self.boundaries.append(dict(RuleId=rid, EquipmentId=unit, PeriodEnd=iso(end),
                                            Margin=round(margin,9), NoiseWidth=width, Condition=condition))
        rs.previous_condition = condition
        rs.consecutive = rs.consecutive+1 if condition else 0
        if rs.consecutive >= r["consecutive"] and rs.raised_at is None:
            evidence = dict(SignalId=sid, Mean60=mean, WindowCount=n)
            if r["statistic"] == "last_minus_mean":
                evidence.update(Last=val, Diff=diff)
            else:
                evidence.update(Std60=diff)
            self._event(unit, rid, "RAISED", end, now, window, evidence, stat=diff)
        self._clear(unit, rid, condition, end, now, window)

    def _accept_hit(self, j, entry, now):
        end, member, ts, value = entry
        prev = j.hits.get(member)
        if prev is None or end < prev[0]:
            j.hits[member] = (end, ts, value)
        r = self.rules[j.rule]
        if len(j.hits) < r["min_affected"] or self.states[j.cause, j.rule].raised_at is not None:
            return
        decision = sorted(hit[0] for hit in j.hits.values())[r["min_affected"]-1]
        evidence = dict(Cause=dict(SignalId=r["cause"]["signal"], Threshold=r["cause"]["threshold"],
                                   Values=list(j.activation_samples)),
                        Affected=[dict(EquipmentId=u, SignalId=r["effect"]["signal"],
                                       SourceTimestamp=j.hits[u][1], Value=j.hits[u][2]) for u in sorted(j.hits)])
        self._event(j.cause, j.rule, "RAISED", decision, now, (j.start,j.limit), evidence, j.hits)

    def _cause(self, j, end, now, last, grace):
        r = self.rules[j.rule]
        sid = r["cause"]["signal"]
        if sid not in last:
            return
        rs = self.states[j.cause, j.rule]
        value, ts = last[sid]
        condition = threshold(value, r["cause"])
        if j.limit is not None and end > j.limit and rs.raised_at is None:
            j.reset(j.limit)
        rs.consecutive = rs.consecutive+1 if condition and not grace else 0
        if condition and not grace:
            if not j.samples or j.samples[-1][0] != ts:
                j.samples.append([ts, value])
            if j.start is None and rs.consecutive >= r["consecutive"]:
                j.start = end
                j.activation_samples = list(j.samples)
            if j.start is not None:
                j.limit = end + r["window_s"]*1000
        else:
            j.samples.clear()
        j.cause_end = end
        if j.start is not None:
            waiting, j.pending = j.pending, []
            for hit in waiting:
                if hit[0] > j.limit:
                    j.pending.append(hit)
                elif hit[0] >= j.start and not grace:
                    self._accept_hit(j, hit, now)
            self._clear(j.cause, j.rule, condition, end, now, (j.start,j.limit), j.hits)
        else:
            j.pending = [hit for hit in j.pending if hit[0] > end]

    def bundle(self, summary, now):
        unit = summary["EquipmentId"]
        end = epoch_ms(summary["PeriodEnd"])
        if summary["State"] == self.maint:
            return
        self._down_timer(unit, end - CONFIRM_MS, now)
        grace = self.in_grace(unit, end)
        last = summary["LastValues"]
        rid = self.stat_rules.get(catalog().units[unit].equipment_type)
        if rid:
            self._statistics(rid, unit, end, now, last, grace)
        if unit in self.joins:
            self._cause(self.joins[unit], end, now, last, grace)
        if grace:
            return
        for j in self.by_member.get(unit, ()):
            r = self.rules[j.rule]["effect"]
            if r["signal"] not in last:
                continue
            value, ts = last[r["signal"]]
            if not threshold(value, r):
                continue
            entry = (end, unit, ts, value)
            if j.start is not None and j.start <= end <= j.limit:
                self._accept_hit(j, entry, now)
            elif j.cause_end is None or end > j.cause_end:
                insort(j.pending, entry)
