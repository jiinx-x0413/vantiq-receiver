"""ForwardService: spool-backed, at-least-once delivery to the sim.

Receives telemetry signals/reports and PC3-judged events, projects
them onto sim wire shapes (see normalize.py — projection only, no
judging), durably spools them, and POSTs batches to the sim
product plane. Delivery is at-least-once: rows are acked (deleted)
only after a 2xx, so crashes/resends are safe because the sim
dedups by message_id (telemetry) / event_id (events).
"""

from __future__ import annotations

import logging
import threading
import time
import uuid
from collections import deque
from typing import Any, Callable, Optional

from .normalize import (
    event_to_envelope,
    reading_to_message,
    report_to_messages,
    signal_to_message,
)
from .spool import Spool

log = logging.getLogger("receiver.forwarder")


def _iso_ms(ms: int) -> str:
    import datetime

    dt = datetime.datetime(1970, 1, 1, tzinfo=datetime.timezone.utc)
    dt = dt + datetime.timedelta(milliseconds=int(ms))
    return dt.isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _utc_now_iso() -> str:
    import datetime

    now = datetime.datetime.now(datetime.timezone.utc)
    return now.strftime("%Y-%m-%dT%H:%M:%S.") + f"{now.microsecond // 1000:03d}Z"


_httpx_client: Any = None
_httpx_client_lock = threading.Lock()


def _shared_httpx_client():
    """송신 스레드들이 공유하는 httpx 클라이언트 (건별 생성 금지).

    httpx.post()는 호출마다 Client와 SSL 컨텍스트(CA 번들 파싱)를 새로
    만들어 건당 수십 ms를 낭비한다 — 프로파일에서 ssl.create_default_context가
    최상위 leaf였다. httpx.Client는 스레드 안전하다.
    """
    global _httpx_client
    if _httpx_client is None:
        with _httpx_client_lock:
            if _httpx_client is None:
                import httpx

                _httpx_client = httpx.Client(timeout=10.0)
    return _httpx_client


def _httpx_poster(url: str, payload: dict, headers: dict) -> int:
    resp = _shared_httpx_client().post(url, json=payload, headers=headers)
    return int(resp.status_code)


class ForwardService:
    def __init__(self, spool: Spool, poster: Optional[Callable] = None, *,
                 ingest_url: str = "", events_url: str = "",
                 token: str = "", batch: int = 500,
                 event_batch: int = 100, interval_s: float = 0.05,
                 retry_base_s: float = 0.2,
                 retry_max_s: float = 5.0,
                 db_sink: Any = None,
                 log_sink: Any = None,
                 arrivals_every: int = 100) -> None:
        self._spool = spool
        self._poster = poster or _httpx_poster
        self._ingest_url = str(ingest_url or "")
        self._events_url = str(events_url or "")
        self._token = str(token or "")
        self._batch = max(int(batch or 500), 1)
        self._event_batch = max(int(event_batch or 100), 1)
        self._interval_s = max(float(interval_s or 0.05), 0.005)
        self._retry_base_s = max(float(retry_base_s or 0.2), 0.01)
        self._retry_max_s = max(float(retry_max_s or 5.0),
                                self._retry_base_s)
        # Optional DB bulk sink (DATABASE_ENABLED). Hooks fire AFTER
        # the spool commit and are fully fail-open: DB trouble can
        # never block or lose forwarding.
        self.db_sink = db_sink
        # Optional record sink (arrivals/counts/events/errors JSONL).
        # Purely additive accounting; None = no recording.
        self.log_sink = log_sink
        # Optional test1 bundle/judge engine (spec 5절): feeds from
        # submit_signal, records bundles/events via the log sink.
        # Set per run by composition; None = relay only.
        self.test1_engine = None
        self._engine_warned = False
        self._engine_q = None
        self._engine_thread = None
        self._arrivals_every = max(int(arrivals_every or 100), 1)
        self._arrival_seen = 0
        self._proto_counts: dict = {}
        self._duplicates = 0
        self._seq_ooo = 0
        self._event_duplicates = 0
        self._late = 0
        self._other_run = 0
        self._bundle_duplicates = 0
        # Set by composition per run ("" = no gating, nostart accepts all).
        self.current_run_id: str = ""
        self._seen_event_ids: dict = {}
        self._seen_bundle_ids: dict = {}
        self._bundle_last_seq: dict = {}
        # _track_message의 스트라이프: 전역 카운터 락과 분리해
        # lane 스레드 간 경합을 줄인다 (스트림은 프로토콜·설비 귀속).
        self._track_stripes = [
            {"lock": threading.Lock(), "seen": {}, "last_ts": {},
             "last_arr": {}, "max_gap": {}, "dup": 0, "ooo": 0}
            for _ in range(32)]
        self._seq_lock = threading.Lock()
        self._seq: dict = {}
        self._latest: dict = {}
        self._latest_lock = threading.Lock()
        self._recent_events: list = []
        self._recent_lock = threading.Lock()
        self._event_seq = 0
        self._stop = threading.Event()
        self._threads: list = []
        self.received_telemetry = 0
        self.received_events = 0
        self.dlq = 0
        self.sent_telemetry = 0
        self.sent_events = 0
        self.retries = 0
        self._counter_lock = threading.Lock()
        # Rolling sim POST latencies (ms) for the summary p95 cell.
        # Appended by both sender threads; bounded so a long soak
        # cannot grow memory (old samples age out).
        self._send_latency_ms: deque = deque(maxlen=2000)
        self._latency_lock = threading.Lock()

    # -- sequencing / latest ---------------------------------------------
    def _next_seq(self, equipment_id: str, signal_id: str) -> int:
        key = (equipment_id, signal_id)
        with self._seq_lock:
            nxt = int(self._seq.get(key, 0)) + 1
            self._seq[key] = nxt
            return nxt

    def _note_latest(self, messages) -> None:
        try:
            with self._latest_lock:
                for m in messages or []:
                    unit = m.get("equipment_id")
                    sid = m.get("signal_id")
                    if not unit or not sid:
                        continue
                    view = self._latest.setdefault(unit, {
                        "EquipmentType": m.get("equipment_type", ""),
                        "Zone": m.get("zone", ""),
                        "Last": {},
                    })
                    view["Last"][sid] = [m.get("value"),
                                         m.get("event_time", "")]
        except Exception:
            pass

    # -- record tracking (additive accounting, never blocks) --------------)

    @staticmethod
    def _proto_name(protocol: str) -> str:
        p = str(protocol or "").upper()
        if p.startswith("K"):
            return "Kafka"
        if p.startswith("M"):
            return "MQTT"
        return "REST"

    def _dup_ooo_totals(self):
        """중복/순서역행 누적 (전역분 + 스트라이프 합)."""
        dup = int(self._duplicates)
        ooo = int(self._seq_ooo)
        for stripe in self._track_stripes:
            with stripe["lock"]:
                dup += stripe["dup"]
                ooo += stripe["ooo"]
        return dup, ooo

    def _track_message(self, msg: dict, protocol: str, *,
                       count_received: bool = True) -> None:
        try:
            if count_received:
                name = self._proto_name(protocol)
                with self._counter_lock:
                    self._proto_counts[name] = (
                        self._proto_counts.get(name, 0) + 1)
            equip = str(msg.get("equipment_id") or "")
            sid = str(msg.get("signal_id") or "")
            stripe = self._track_stripes[
                hash((equip, sid)) % len(self._track_stripes)]
            with stripe["lock"]:
                mid = str(msg.get("message_id") or "")
                if mid:
                    seen = stripe["seen"]
                    if mid in seen:
                        stripe["dup"] += 1
                    else:
                        seen[mid] = True
                        if len(seen) > 8192:
                            seen.pop(next(iter(seen)))
                ts = str(msg.get("event_time") or "")
                key = (equip, sid)
                prev_ts = stripe["last_ts"].get(key)
                if prev_ts is not None and ts and ts < prev_ts:
                    stripe["ooo"] += 1
                elif ts:
                    stripe["last_ts"][key] = ts
                now_ms = int(time.monotonic() * 1000)
                prev_arr = stripe["last_arr"].get(equip)
                if prev_arr is not None and now_ms > prev_arr:
                    gap = now_ms - prev_arr
                    if gap > stripe["max_gap"].get(equip, 0):
                        stripe["max_gap"][equip] = gap
                stripe["last_arr"][equip] = now_ms
        except Exception:
            pass

    def _record_arrival(self, rec: dict) -> None:
        sink = self.log_sink
        if sink is None:
            return
        try:
            self._arrival_seen += 1
            if (self._arrival_seen - 1) % self._arrivals_every != 0:
                return
            sink.on_arrival(rec)
        except Exception:
            pass

    def snapshot_counters(self) -> dict:
        dup_total, ooo_total = self._dup_ooo_totals()
        with self._counter_lock:
            return {
                "received_by_protocol": {
                    "Kafka": int(self._proto_counts.get("Kafka", 0)),
                    "MQTT": int(self._proto_counts.get("MQTT", 0)),
                    "REST": int(self._proto_counts.get("REST", 0)),
                },
                "duplicates": int(dup_total),
                "seq_ooo": int(ooo_total),
                "late": int(self._late),
                "other_run": int(self._other_run),
                "bundle_duplicates": int(self._bundle_duplicates),
                "event_duplicates": int(self._event_duplicates),
                "dlq": int(self.dlq),
                "sent_telemetry": int(self.sent_telemetry),
                "sent_events": int(self.sent_events),
                "retries": int(self.retries),
            }

    def drain_max_gap(self) -> dict:
        out: dict = {}
        for stripe in self._track_stripes:
            with stripe["lock"]:
                for equip, gap in stripe["max_gap"].items():
                    if gap > out.get(equip, 0):
                        out[equip] = gap
                stripe["max_gap"].clear()
        return out

    def _log_error(self, kind: str, body, reason: str = "unmappable") -> None:
        sink = self.log_sink
        if sink is None:
            return
        try:
            sink.on_error(kind, body, reason)
        except Exception:
            pass

    def note_dlq(self, kind: str, body, reason: str = "unmappable") -> None:
        """Count + record one poison input (broker parse failures)."""
        with self._counter_lock:
            self.dlq += 1
        log.warning("forwarder dlq: %s (%s)", kind, reason)
        self._log_error(kind, body, reason)

    # -- run gating (OtherRun: count + drop, never forward) ---------------
    @staticmethod
    def _run_id_of(body, headers=None) -> str:
        try:
            for key, value in (headers or {}).items():
                if str(key).lower() in ("run-id", "x-run-id") and value:
                    return str(value)
        except Exception:
            pass
        try:
            if isinstance(body, dict) and body.get("RunId"):
                return str(body["RunId"])
        except Exception:
            pass
        return ""

    def _is_other_run(self, run_id: str) -> bool:
        current = str(self.current_run_id or "")
        if not current or not run_id or str(run_id) == current:
            return False
        with self._counter_lock:
            self._other_run += 1
        log.log(logging.DEBUG,
                "forwarder: other-run message dropped (run=%s current=%s)",
                run_id, current)
        return True

    # -- submit side (lanes / REST) ---------------------------------------
    def _sink_call(self, hook: str, *args) -> None:
        sink = self.db_sink
        if sink is None:
            return
        try:
            getattr(sink, hook)(*args)
        except Exception:
            pass

    def _prepare_signal(self, body, headers, protocol, sent_at_ms):
        """Normalize + track one signal. Returns (msg, consumed).

        consumed=True means the caller must not enqueue (DLQ/other-run are
        counted and deliberately consumed, never wedging the lane).
        """
        msg = signal_to_message(body, headers, protocol, self._next_seq)
        if msg is None:
            with self._counter_lock:
                self.dlq += 1
            log.warning("forwarder dlq: unmappable signal body")
            self._log_error("signal", body)
            return None, True
        self._track_message(msg, protocol)
        if self._is_other_run(self._run_id_of(body, headers)):
            return None, True  # counted (Received + OtherRun), never forwarded
        # 샘플링 게이트를 먼저 통과한 경우에만 도착 레코드를 만든다
        # (전 건에 대해 시각 문자열을 만들지 않는다).
        if self.log_sink is not None:
            self._arrival_seen += 1
            if (self._arrival_seen - 1) % self._arrivals_every == 0:
                try:
                    self.log_sink.on_arrival({
                        "MessageId": str((body or {}).get("MessageId") or
                                         msg.get("message_id") or ""),
                        "EquipmentId": msg.get("equipment_id", ""),
                        "SignalId": msg.get("signal_id", ""),
                        "SourceTimestamp": msg.get("event_time", ""),
                        "ArrivedAt": _utc_now_iso(),
                        "Protocol": self._proto_name(protocol),
                        "SentAt": (_iso_ms(int(sent_at_ms))
                                   if sent_at_ms else None),
                    })
                except Exception:
                    pass
        return msg, False

    def submit_signal(self, body, headers=None, protocol: str = "",
                      sent_at_ms=None) -> bool:
        return self.submit_signals_batch(
            [(body, headers, protocol, sent_at_ms)])[0]

    def submit_signals_batch(self, items) -> list:
        """Submit many signals with ONE spool commit for the whole batch.

        items: [(body, headers, protocol, sent_at_ms), ...]
        Returns per-item ok flags (DLQ/other-run count as consumed=True;
        spool failure marks every accepted item False so the lane holds
        its offsets and redelivers the batch).
        """
        results = [True] * len(items)
        payloads: list = []
        accepted: list = []
        for idx, (body, headers, protocol, sent_at_ms) in enumerate(items):
            msg, consumed = self._prepare_signal(
                body, headers, protocol, sent_at_ms)
            if consumed:
                continue
            payloads.append(msg)
            accepted.append((idx, msg, body, headers))
        if not payloads:
            return results
        ok = self._enqueue("telemetry", payloads, count_event=False)
        if not ok:
            for idx, _msg, _body, _headers in accepted:
                results[idx] = False
            return results
        for _idx, msg, body, headers in accepted:
            self._sink_call("on_signal", msg, body)
            self._feed_test1_engine(body, headers)
        return results

    def attach_engine_worker(self) -> None:
        """엔진 공급을 전용 스레드로 분리한다 (lane 스레드는 큐에 넣고 복귀).

        워커가 없으면 _feed_test1_engine이 직접 공급한다 (테스트/폴백).
        """
        if getattr(self, "test1_engine", None) is None:
            return
        if self._engine_thread is not None:
            return
        import queue as _queue

        self._engine_q = _queue.Queue()
        self._engine_thread = threading.Thread(
            target=self._engine_loop, name="test1-engine", daemon=True)
        self._engine_thread.start()

    def detach_engine_worker(self) -> None:
        """엔진 큐를 끝까지 비운 뒤 워커를 종료한다 (join, 타임아웃 포함)."""
        q = self._engine_q
        t = self._engine_thread
        self._engine_q = None
        self._engine_thread = None
        if q is not None:
            q.put(None)
        if t is not None:
            t.join(timeout=30.0)

    def _engine_loop(self) -> None:
        q = self._engine_q
        eng = self.test1_engine
        if eng is None or q is None:
            return
        while True:
            item = q.get()
            if item is None:
                break
            body, headers, arrival_ms = item
            try:
                eng.feed_envelope(
                    {"Headers": headers, "Body": body},
                    arrival_ms=arrival_ms)
            except Exception as exc:  # fail-open
                if not self._engine_warned:
                    self._engine_warned = True
                    log.warning("test1 engine feed failed (fail-open): %s: %s",
                                type(exc).__name__, exc)

    def _feed_test1_engine(self, body, headers) -> None:
        """시험1 묶음·판정 엔진에 표본을 넘긴다 (기록 전용, 실패해도 중계는 계속)."""
        eng = getattr(self, "test1_engine", None)
        if eng is None:
            return
        import time as _time

        arrival_ms = int(_time.time() * 1000)
        q = self._engine_q
        if q is not None:
            q.put((body, dict(headers or {}), arrival_ms))
            return
        try:
            eng.feed_envelope(
                {"Headers": dict(headers or {}), "Body": body},
                arrival_ms=arrival_ms)
        except Exception as exc:  # fail-open
            if not self._engine_warned:
                self._engine_warned = True
                log.warning("test1 engine feed failed (fail-open): %s: %s",
                            type(exc).__name__, exc)

    def submit_reading(self, reading) -> bool:
        msg = reading_to_message(reading, self._next_seq)
        if msg is None:
            with self._counter_lock:
                self.dlq += 1
            self._log_error("reading", reading)
            return True
        protocol = str(getattr(reading, "protocol", "") or "REST")
        self._track_message(msg, protocol)
        self._record_arrival({
            "MessageId": msg.get("message_id", ""),
            "EquipmentId": msg.get("equipment_id", ""),
            "SignalId": msg.get("signal_id", ""),
            "SourceTimestamp": msg.get("event_time", ""),
            "ArrivedAt": _utc_now_iso(),
            "Protocol": self._proto_name(protocol),
            "SentAt": None,
        })
        ok = self._enqueue("telemetry", [msg], count_event=False)
        if ok:
            self._sink_call("on_signal", msg, None)
        return ok

    def submit_report(self, body, headers=None, protocol: str = "",
                      sent_at_ms=None) -> bool:
        messages = report_to_messages(body, self._next_seq)
        if messages is None:
            with self._counter_lock:
                self.dlq += 1
            log.warning("forwarder dlq: unmappable report body")
            self._log_error("report", body)
            return True
        # Received counts per report (PC5 parity); per-sample dedup/ooo
        # tracking still runs per expanded message.
        self._track_message(
            {"equipment_id": str(body.get("EquipmentId") or ""),
             "signal_id": "", "event_time": "", "message_id": ""},
            protocol)
        for msg in messages:
            self._track_message(msg, protocol, count_received=False)
        # Late samples (report Late[] -> ":late:" message ids).
        n_late = sum(1 for m in messages
                     if ":late:" in str(m.get("message_id") or ""))
        if n_late:
            with self._counter_lock:
                self._late += n_late
        # Bundle sequence order (per equipment, spec SeqOutOfOrder).
        try:
            seq_v = body.get("Seq")
            if type(seq_v) is int:
                equip = str(body.get("EquipmentId") or "")
                last_seq = self._bundle_last_seq.get(equip)
                if last_seq is not None and seq_v <= last_seq:
                    with self._counter_lock:
                        self._seq_ooo += 1
                if last_seq is None or seq_v > last_seq:
                    self._bundle_last_seq[equip] = seq_v
        except Exception:
            pass
        if self._is_other_run(self._run_id_of(body, headers)):
            return True  # counted (Received + OtherRun), never forwarded
        # Duplicate bundle (same MessageId): record + count, do not
        # forward again (sim dedup is the safety net beyond this window).
        bundle_mid = str(body.get("MessageId") or "")
        if bundle_mid:
            with self._counter_lock:
                is_dup = bundle_mid in self._seen_bundle_ids
                if is_dup:
                    self._bundle_duplicates += 1
                else:
                    self._seen_bundle_ids[bundle_mid] = True
                    if len(self._seen_bundle_ids) > 1_000_000:
                        self._seen_bundle_ids.pop(
                            next(iter(self._seen_bundle_ids)))
            if is_dup:
                sink = self.log_sink
                if sink is not None:
                    try:
                        sink.on_bundle_dup(body)
                    except Exception:
                        pass
                return True
        self._record_arrival({
            "MessageId": str(body.get("MessageId") or ""),
            "EquipmentId": str(body.get("EquipmentId") or ""),
            "SignalId": None,
            "SourceTimestamp": str(body.get("PeriodStart") or ""),
            "ArrivedAt": _utc_now_iso(),
            "Protocol": self._proto_name(protocol),
            "SentAt": (_iso_ms(int(sent_at_ms)) if sent_at_ms else None),
        })
        ok = self._enqueue("telemetry", messages, count_event=False)
        if ok:
            self._sink_call("on_report", body)
            if self.log_sink is not None:
                try:
                    self.log_sink.on_bundle(body)
                except Exception:
                    pass
        return ok

    def submit_event(self, body) -> bool:
        if self._is_other_run(self._run_id_of(body)):
            return True  # counted OtherRun, never forwarded
        eid = ""
        try:
            eid = str((body or {}).get("EventId") or "")
        except Exception:
            eid = ""
        if eid:
            with self._counter_lock:
                if eid in self._seen_event_ids:
                    self._event_duplicates += 1
                    dup = True
                else:
                    self._seen_event_ids[eid] = True
                    if len(self._seen_event_ids) > 1_000_000:
                        self._seen_event_ids.pop(
                            next(iter(self._seen_event_ids)))
                    dup = False
            if dup:
                sink = self.log_sink
                if sink is not None:
                    try:
                        sink.on_event_dup(body)
                    except Exception:
                        pass
                return True  # consumed + counted; sim dedups regardless
        envelope = event_to_envelope(body)
        if envelope is None:
            with self._counter_lock:
                self.dlq += 1
            log.warning("forwarder dlq: unmappable event body")
            self._log_error("event", body)
            return True
        with self._recent_lock:
            self._event_seq += 1
            self._recent_events.append(
                dict(envelope, _seq=self._event_seq))
            if len(self._recent_events) > 2000:
                del self._recent_events[:1000]
        ok = self._enqueue("event", [envelope], count_event=True)
        if ok:
            self._sink_call("on_event", body)
            if self.log_sink is not None:
                try:
                    self.log_sink.on_event(body)
                except Exception:
                    pass
        return ok

    def _enqueue(self, kind: str, payloads: list, *,
                 count_event: bool) -> bool:
        if kind == "telemetry":
            self._note_latest(payloads)
        ok = self._spool.enqueue_and_wait(kind, payloads, timeout_s=None)
        if ok:
            with self._counter_lock:
                if kind == "telemetry":
                    self.received_telemetry += len(payloads)
                else:
                    self.received_events += len(payloads)
        return bool(ok)

    # -- sender side --------------------------------------------------------
    def _headers(self) -> dict:
        headers = {"Content-Type": "application/json"}
        if self._token:
            headers["Authorization"] = f"Bearer {self._token}"
        return headers

    def _sender_loop(self, kind: str) -> None:
        limit = self._event_batch if kind == "event" else self._batch
        backoff = self._retry_base_s
        poison_key = None
        poison_tries = 0
        while not self._stop.is_set():
            rows = self._spool.take(kind, limit)
            if not rows:
                self._stop.wait(self._interval_s)
                continue
            ids = [r[0] for r in rows]
            payloads = [r[1] for r in rows]
            try:
                if kind == "event":
                    doc = {"schema_version": "1.0",
                           "batch_id": f"rx2e-{uuid.uuid4().hex[:12]}",
                           "sent_at": _utc_now_iso(),
                           "events": payloads}
                    url = self._events_url
                else:
                    doc = {"schema_version": "1.0",
                           "batch_id": f"rx2-{uuid.uuid4().hex[:12]}",
                           "sent_at": _utc_now_iso(),
                           "messages": payloads}
                    url = self._ingest_url
                _t0 = time.perf_counter()
                try:
                    status = int(self._poster(url, doc, self._headers()))
                finally:
                    with self._latency_lock:
                        self._send_latency_ms.append(
                            (time.perf_counter() - _t0) * 1000.0)
            except Exception:
                status = 0
            if 200 <= status < 300:
                self._spool.ack(kind, ids)
                with self._counter_lock:
                    if kind == "event":
                        self.sent_events += len(ids)
                    else:
                        self.sent_telemetry += len(ids)
                backoff = self._retry_base_s
                poison_key, poison_tries = None, 0
            elif 400 <= status < 500 and status not in (408, 409, 425, 429):
                # Deterministic rejection (poison batch): retrying the
                # same head batch forever wedges everything behind it.
                # After 3 identical head failures, quarantine to DLQ
                # evidence and ack the spool rows away.
                with self._counter_lock:
                    self.retries += 1
                key = (ids[0], len(ids))
                if key == poison_key:
                    poison_tries += 1
                else:
                    poison_key, poison_tries = key, 1
                if poison_tries >= 3:
                    reason = (f"sim rejected batch status={status} "
                              f"after {poison_tries} tries (quarantined)")
                    log.error("forwarder quarantine: %s kind=%s rows=%d",
                              reason, kind, len(ids))
                    for payload in payloads:
                        self._log_error(kind, payload, reason)
                    with self._counter_lock:
                        self.dlq += len(ids)
                    self._spool.ack(kind, ids)
                    poison_key, poison_tries = None, 0
                    backoff = self._retry_base_s
                else:
                    self._stop.wait(backoff)
                    backoff = min(backoff * 2.0, self._retry_max_s)
            else:
                with self._counter_lock:
                    self.retries += 1
                self._stop.wait(backoff)
                backoff = min(backoff * 2.0, self._retry_max_s)

    def start(self) -> bool:
        if self._threads:
            return True
        if not self._ingest_url and not self._events_url:
            return False
        self._stop.clear()
        for kind in ("telemetry", "event"):
            url = self._ingest_url if kind == "telemetry" else self._events_url
            if not url:
                continue
            t = threading.Thread(target=self._sender_loop, args=(kind,),
                                 name=f"forwarder-{kind}", daemon=True)
            t.start()
            self._threads.append(t)
        return True

    def stop(self, timeout: float = 5.0) -> None:
        self._stop.set()
        for t in self._threads:
            try:
                t.join(timeout=max(float(timeout or 0.0), 0.0))
            except Exception:
                pass
        self._threads = []

    def is_running(self) -> bool:
        return any(t.is_alive() for t in self._threads)

    # -- read side (compat endpoints) ---------------------------------------
    def latest_snapshot(self, equipment: str = "", limit: int = 700) -> dict:
        with self._latest_lock:
            if equipment:
                one = self._latest.get(equipment)
                return {equipment: one} if one else {}
            items = list(self._latest.items())[:max(int(limit or 700), 1)]
            return {k: dict(v, Last=dict(v.get("Last") or {}))
                    for k, v in items}

    def recent_events(self) -> list:
        with self._recent_lock:
            return list(self._recent_events)

    def events_since(self, since: int = 0, limit: int = 200) -> tuple:
        """GET /events compat: (items after cursor, latest seq)."""
        with self._recent_lock:
            items = [e for e in self._recent_events
                     if int(e.get("_seq", 0)) > int(since or 0)]
            latest = self._event_seq
        return items[:max(int(limit or 200), 1)], latest

    def p95_latency_ms(self) -> float:
        """95th percentile of recent sim POST latencies (0.0 if none)."""
        with self._latency_lock:
            samples = sorted(self._send_latency_ms)
        if not samples:
            return 0.0
        idx = max(0, int(-(-0.95 * len(samples) // 1)) - 1)
        return float(samples[min(idx, len(samples) - 1)])

    def stats(self) -> dict:
        dup_total, ooo_total = self._dup_ooo_totals()
        with self._counter_lock:
            base = {
                "received_telemetry": self.received_telemetry,
                "received_events": self.received_events,
                "dlq": self.dlq,
                "sent_telemetry": self.sent_telemetry,
                "sent_events": self.sent_events,
                "retries": self.retries,
                "late": self._late,
                "other_run": self._other_run,
                "bundle_duplicates": self._bundle_duplicates,
                "duplicates": dup_total,
                "seq_ooo": ooo_total,
                "event_duplicates": self._event_duplicates,
            }
        base["spool"] = self._spool.counts()
        base["running"] = self.is_running()
        return base
