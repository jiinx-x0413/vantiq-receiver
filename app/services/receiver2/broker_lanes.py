"""브로커 수신 lane (중계 전용 — 판정 없음).

- 시험1(1→5): SENDER broker. Kafka fab.telemetry.* 15topic(45 partition,
  안정 consumer group, 커밋된 offset부터 재개) + MQTT fab/# QoS1
  (persistent session).
- 시험2(1→3→5): EDGE broker. Kafka fab.report.* 15topic + fab.report.events
  (partition은 런타임 발견) + MQTT rep/# QoS1 (persistent session).

스레드 모델: lane당 데몬 스레드 1개 (동기 poll 루프). framing 후
forwarder 제출 메서드를 직접 호출한다. 제출은 spool durable 기록까지
블로킹하므로 Kafka offset은 스풀 커밋 뒤에만 전진한다 (크래시 시
브로커가 재전송하고 sim이 중복 제거). 스풀이 차면 제출이 대기 →
lane이 poll을 멈춰 브로커가 보관한다 (백프레셔, 유실 아님).

Ready (11.1절): Kafka=offset 할당 완료, MQTT=SUBACK 수신, REST=상시 True.
"""
from __future__ import annotations

import json
import logging
import os
import queue
import threading
import time
import uuid

log = logging.getLogger("receiver.lanes")


def _advance_offset(last_ok: dict, blocked: set, key, offset, ok: bool) -> None:
    """Contiguous per-partition commit cursor (pure, unit-testable).

    Once a record in a partition fails, no later record in that
    partition may advance the committed offset past it in this batch
    (they are still processed; the redelivery the lagging offset
    causes is deduped downstream by message_id).
    """
    if key in blocked:
        return
    if ok:
        last_ok[key] = offset
    else:
        blocked.add(key)


def _utc_now_iso() -> str:
    import datetime
    now = datetime.datetime.now(datetime.timezone.utc)
    return now.strftime("%Y-%m-%dT%H:%M:%S.") + f"{now.microsecond // 1000:03d}Z"


def _parse_json_bytes(raw) -> dict | None:
    try:
        if isinstance(raw, str):
            raw = raw.encode("utf-8")
        return json.loads(bytes(raw).decode("utf-8"))
    except Exception:
        return None


def spec_zones() -> list:
    """15개 구역. sender-config에서 읽고, 실패하면 사양서 명단."""
    fallback = ["amhs", "cmp", "cvd", "etch_1", "etch_2", "implant",
                "litho_1", "litho_2", "metrology", "pre_clean", "pvd_ald",
                "rework", "thermal", "wafer_receive", "wet_post"]
    try:
        from pathlib import Path
        import yaml
        cfg_path = (Path(__file__).resolve().parents[3]
                    / "configs" / "sender-config.yaml")
        if not cfg_path.is_file():
            return fallback
        cfg = yaml.safe_load(cfg_path.read_text(encoding="utf-8")) or {}
        zones = set()
        for spec in (cfg.get("equipment", {}) or {}).values():
            if not isinstance(spec, dict):
                continue
            # Only Kafka-served zones get Kafka topics (15 of 24 catalog
            # zones; the rest are MQTT/REST-only units). Mirrors
            # gateway_ingest.config.load_gateway_routes.
            if spec.get("protocol") != "Kafka":
                continue
            for zone in spec.get("zones", []) or []:
                zones.add(str(zone).lower())
        if zones:
            return sorted(zones)
    except Exception:
        pass
    return fallback


def telemetry_topics() -> list:
    return [f"fab.telemetry.{z}" for z in spec_zones()]


def report_topics() -> list:
    return [f"fab.report.{z}" for z in spec_zones()]


EVENTS_TOPIC = "fab.report.events"


def kafka_client_kind() -> str:
    return (os.getenv("KAFKA_CLIENT", "kafka-python") or "kafka-python").lower()


def _kafka_start_at_end() -> bool:
    """RECEIVER_KAFKA_START_OFFSET=end 이면 커밋 offset이 아닌 끝에서 시작한다.

    기본(committed)은 크래시 시 커밋 지점부터 재개하는 무손실 방식이다.
    end는 사양서 4.1의 방식(회차마다 끝 offset 할당)으로, 이전 회차의
    브로커 백로그를 다시 읽지 않으려는 현장 단계용 토글이다.
    """
    return (os.getenv("RECEIVER_KAFKA_START_OFFSET", "committed")
            or "committed").strip().lower() == "end"


def _mqtt_clean_session() -> bool:
    """RECEIVER_MQTT_CLEAN_SESSION=1 이면 새 세션으로 붙어 이전 회차의
    브로커 세션 큐를 이어받지 않는다. 기본은 지속 세션(무손실)."""
    return (os.getenv("RECEIVER_MQTT_CLEAN_SESSION", "")
            or "").strip().lower() in ("1", "true", "yes", "on")


def _kafka_procs() -> int:
    """Kafka 소비 워커 프로세스 수 (기본 6, 1이면 인프로세스 단일 스레드)."""
    try:
        n = int(os.getenv("RECEIVER_KAFKA_PROCS", "6") or 6)
    except (TypeError, ValueError):
        return 1
    return max(1, min(n, 16))


def _mqtt_worker_enabled() -> bool:
    """MQTT 전용 워커 프로세스 사용 여부 (기본 켜짐, =0 이면 인프로세스)."""
    return (os.getenv("RECEIVER_MQTT_WORKER_PROCESS", "1")
            or "1").strip().lower() not in ("0", "false", "no", "off")


def _split_partitions(parts: list, n: int) -> list:
    """파티션 목록을 워커 수만큼 라운드로빈으로 나눈 부분집합 리스트."""
    n = max(1, int(n or 1))
    return [parts[i::n] for i in range(n)]


def _parse_confluent_record(m):
    """confluent 레코드 → rec dict. 독 레코드는 None, 예외는 호출자가 처리."""
    headers = {}
    for item in (m.headers() or []):
        try:
            k, v = item
            headers[str(k)] = (
                v.decode("utf-8") if isinstance(
                    v, (bytes, bytearray)) else v)
        except Exception:
            continue
    key = m.key()
    if isinstance(key, (bytes, bytearray)):
        try:
            key = bytes(key).decode("utf-8")
        except Exception:
            key = str(key)
    body = _parse_json_bytes(m.value())
    if body is None:
        return None
    topic = m.topic()
    if isinstance(topic, (bytes, bytearray)):
        topic = topic.decode("utf-8", "ignore")
    try:
        _sent_ms = m.timestamp()[1]
    except Exception:
        _sent_ms = None
    return {"transport": "kafka", "topic": topic,
            "key": key, "headers": headers,
            "body": body,
            "partition": m.partition(),
            "offset": m.offset(),
            "sent_at_ms": _sent_ms}


def _kafka_worker_main(cfg, out_q, ack_conn) -> None:
    """Kafka 소비 워커 프로세스: 담당 파티션만 읽어 배치로 메인에 넘긴다.

    오프셋 확정은 메인의 스풀 커밋 ACK를 받은 뒤에만 한다 (연속된
    시퀀스까지만 커밋). 파싱 실패(독)는 로그를 남기고 오프셋에
    포함해 함께 확정한다.
    """
    wid = cfg["worker_id"]
    try:
        from confluent_kafka import Consumer, TopicPartition
    except Exception as exc:  # pragma: no cover - import failure path
        out_q.put(("fatal", wid, f"{type(exc).__name__}: {exc}"))
        return
    consumer = Consumer({
        "bootstrap.servers": cfg["host"],
        "enable.auto.commit": False,
        "group.id": cfg["group_id"],
    })
    parts = [TopicPartition(t, p) for t, p in cfg["partitions"]]
    committed = {}
    if not cfg.get("start_at_end"):
        try:
            committed = {(c.topic, c.partition): c.offset
                         for c in consumer.committed(parts, timeout=5.0)}
        except Exception:
            committed = {}
    for tp in parts:
        start = committed.get((tp.topic, tp.partition), -1)
        if start is not None and start >= 0:
            tp.offset = int(start)
        else:
            # -1(OFFSET_END) 센티넬은 첫 fetch 때 해석돼 그 사이에 도착한
            # 메시지를 건너뛸 수 있다. 절댓값 high로 고정한다.
            try:
                _lo, high = consumer.get_watermark_offsets(tp, timeout=5.0)
                tp.offset = int(high)
            except Exception:
                tp.offset = -1
    consumer.assign(parts)
    out_q.put(("ready", wid))

    seq = 0
    pending: dict = {}
    acked: set = set()
    next_commit = 0

    def drain_acks():
        nonlocal next_commit
        while ack_conn.poll(0):
            try:
                aseq, ok = ack_conn.recv()
            except EOFError:
                return
            if ok:
                acked.add(aseq)
            while next_commit in acked:
                offs = pending.pop(next_commit, [])
                if offs:
                    try:
                        consumer.commit(
                            offsets=[TopicPartition(t, p, o + 1)
                                     for t, p, o in offs],
                            async_=False)
                    except Exception:
                        pass
                acked.discard(next_commit)
                next_commit += 1

    while True:
        try:
            msgs = consumer.consume(1000, 0.5)
        except Exception:
            drain_acks()
            continue
        drain_acks()
        items = []
        metas = []
        for m in msgs:
            if m is None:
                continue
            try:
                if m.error() is not None:
                    continue
            except Exception:
                pass
            metas.append((m.topic(), m.partition(), m.offset()))
            try:
                rec = _parse_confluent_record(m)
            except Exception as exc:
                log.warning("kafka worker %s parse failed (consuming): %s: %s",
                            wid, type(exc).__name__, exc)
                continue
            if rec is None:
                log.warning("kafka worker %s unparseable record %s/%s@%s (dlq)",
                            wid, m.topic(), m.partition(), m.offset())
                continue
            items.append(rec)
        if metas:
            out_q.put((wid, seq, items, metas))
            pending[seq] = metas
            seq += 1
            drain_acks()
    # unreachable: 부모가 terminate 한다


# --------------------------------------------------------------------------
# Kafka lane (동기 스레드)
# --------------------------------------------------------------------------
class KafkaLane:
    """한 broker의 topic 묶음 1개. events topic이면 partition 런타임 발견."""

    def __init__(self, host: str, topics: list, on_record,
                 discover_partitions: bool = False,
                 poll_s: float = 0.5, batch_n: int = 1000,
                 name: str = "kafka", on_parse_error=None,
                 on_batch=None) -> None:
        self.host = host
        self.topics = list(topics)
        self._cb = on_record
        self._on_batch = on_batch
        self._on_parse_error = on_parse_error
        self._last_poll_error_log = 0.0
        self._discover = discover_partitions
        self._poll_s = poll_s
        self._batch_n = batch_n
        self.name = name
        self.ready = threading.Event()
        self.received = 0
        self.errors = 0
        self._stop = threading.Event()
        self._thread = None
        self._mp_procs_list: list = []
        self._mp_conns: dict = {}
        self._mp_out_q = None
        self._mp_ready_ids: set = set()
        self._mp_total = 0

    def start(self) -> None:
        if _kafka_procs() > 1 and self._on_batch is not None:
            try:
                if self._start_mp(_kafka_procs()):
                    self._thread = threading.Thread(
                        target=self._run_mp_intake, daemon=True,
                        name=f"lane-{self.name}-intake")
                    self._thread.start()
                    return
            except Exception as exc:
                log.warning("kafka lane %s mp start failed, in-process fallback: %s",
                            self.name, exc)
                self._stop_mp()
        self._thread = threading.Thread(target=self._run, daemon=True,
                                        name=f"lane-{self.name}")
        self._thread.start()

    def _stop_mp(self) -> None:
        procs = self._mp_procs_list
        self._mp_procs_list = []
        self._mp_conns = {}
        for proc, _conn in procs:
            try:
                if proc.is_alive():
                    proc.terminate()
            except Exception:
                pass
        for proc, _conn in procs:
            try:
                proc.join(timeout=3.0)
                if proc.is_alive():
                    proc.kill()
                    proc.join(timeout=2.0)
            except Exception:
                pass

    def _start_mp(self, n: int) -> bool:
        """파티션을 나눠 워커 프로세스를 띄운다. 실패하면 False (폴백)."""
        import multiprocessing as _mp

        from confluent_kafka import Consumer, TopicPartition  # noqa: F401

        group_id = os.getenv("RECEIVER_KAFKA_GROUP", "vantiq-receiver-fwd")
        tmp = Consumer({"bootstrap.servers": self.host,
                        "group.id": group_id + "-probe",
                        "enable.auto.commit": False})
        parts_all: list = []
        try:
            for t in self.topics:
                try:
                    meta = tmp.list_topics(topic=t, timeout=5.0)
                    plist = sorted(meta.topics[t].partitions.keys())
                except Exception:
                    plist = []
                if not plist:
                    plist = [0, 1, 2]
                parts_all.extend((t, p) for p in plist)
        finally:
            tmp.close()
        if not parts_all:
            return False
        ctx = _mp.get_context("spawn")
        out_q = ctx.Queue()
        subsets = [s for s in _split_partitions(parts_all, n) if s]
        for wid, subset in enumerate(subsets):
            parent_conn, child_conn = ctx.Pipe(duplex=True)
            cfg = {"host": self.host, "group_id": group_id,
                   "start_at_end": _kafka_start_at_end(),
                   "worker_id": wid, "partitions": subset}
            proc = ctx.Process(target=_kafka_worker_main,
                               args=(cfg, out_q, child_conn), daemon=True)
            proc.start()
            self._mp_procs_list.append((proc, parent_conn))
            self._mp_conns[wid] = parent_conn
        if not self._mp_procs_list:
            return False
        self._mp_out_q = out_q
        self._mp_total = len(self._mp_procs_list)
        self._mp_ready_ids = set()
        log.info("kafka lane %s mp workers=%d partitions=%d",
                 self.name, self._mp_total, len(parts_all))
        return True

    def _run_mp_intake(self) -> None:
        while not self._stop.is_set():
            try:
                item = self._mp_out_q.get(timeout=0.5)
            except Exception:
                if self._mp_procs_list and all(
                        not p.is_alive() for p, _c in self._mp_procs_list):
                    log.error("kafka lane %s all mp workers died", self.name)
                    break
                continue
            kind = item[0]
            if kind == "ready":
                self._mp_ready_ids.add(item[1])
                if len(self._mp_ready_ids) >= self._mp_total:
                    self.ready.set()
                    log.info("kafka lane %s ready (%d workers)",
                             self.name, self._mp_total)
                continue
            if kind == "fatal":
                self.errors += 1
                log.error("kafka lane %s worker %s fatal: %s",
                          self.name, item[1], item[2])
                continue
            wid, seq, recs, _metas = item
            self.received += len(recs)
            try:
                oks = self._on_batch(recs)
                ok_all = all(oks)
            except Exception as exc:
                self.errors += 1
                log.warning("kafka lane %s batch submit failed: %s: %s",
                            self.name, type(exc).__name__, exc)
                ok_all = False
            conn = self._mp_conns.get(wid)
            if conn is not None:
                try:
                    conn.send((seq, ok_all))
                except Exception:
                    pass

    def stop(self, timeout: float = 5.0) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=timeout)
        self._stop_mp()

    def _run(self) -> None:
        try:
            if kafka_client_kind() == "confluent":
                self._run_confluent()
            else:
                self._run_kafka_python()
        except Exception as exc:
            self.errors += 1
            log.error("kafka lane %s died: %s: %s", self.name,
                      type(exc).__name__, exc, exc_info=True)

    # -- kafka-python --
    def _run_kafka_python(self) -> None:
        from kafka import KafkaConsumer, TopicPartition
        consumer = KafkaConsumer(
            bootstrap_servers=self.host,
            enable_auto_commit=False,
            # 안정 group: 스풀 커밋 뒤 수동 커밋한 offset부터 재개한다.
            # group_id=None이면 커밋 자체가 불가능해 크래시 시 백로그 유실.
            group_id=os.getenv("RECEIVER_KAFKA_GROUP",
                               "vantiq-receiver-fwd"),
            request_timeout_ms=10000,
            # api_version_auto_timeout_ms는 설치된 kafka-python(3.0.x)이
            # 모르는 설정이라 빼지 않으면 lane이 시작 즉시 죽는다(기본값과 동일).
        )
        try:
            parts: list = []
            for t in self.topics:
                try:
                    plist = consumer.partitions_for_topic(t)
                except Exception:
                    plist = None
                if not plist:
                    plist = range(3)  # 배포 확정 전 가정값 (사양서 2절)
                parts.extend(TopicPartition(t, p) for p in plist)
            consumer.assign(parts)
            # 커밋된 offset이 있으면 거기서 재개 (크래시 무손실),
            # 없으면 끝 offset (첫 기동). 제출(스풀 커밋) 뒤에만 전진.
            try:
                ends = consumer.end_offsets(parts)
            except Exception:
                ends = {}
            for tp in parts:
                done = False
                start_off = None
                if not _kafka_start_at_end():
                    try:
                        committed = consumer.committed(tp)
                        if committed is not None and committed.offset >= 0:
                            consumer.seek(tp, committed.offset)
                            start_off = committed.offset
                            done = True
                    except Exception:
                        pass
                if not done:
                    try:
                        start_off = ends.get(tp, 0)
                        consumer.seek(tp, start_off)
                    except Exception:
                        continue
                # 시작 로그: partition별 시작 offset (자기점검 2.1/2.4 증거)
                log.info("kafka lane %s start %s/%s offset=%s",
                         self.name, tp.topic, tp.partition, start_off)
            self.ready.set()
            log.info("kafka lane %s ready (%d partitions)", self.name,
                     len(parts))
            while not self._stop.is_set():
                try:
                    batch = consumer.poll(
                        timeout_ms=int(self._poll_s * 1000) or 500,
                        max_records=self._batch_n)
                except Exception as exc:
                    now = time.monotonic()
                    if now - self._last_poll_error_log > 30.0:
                        self._last_poll_error_log = now
                        self.errors += 1
                        log.warning("kafka lane %s poll error (throttled): %s: %s",
                                    self.name, type(exc).__name__, exc)
                    time.sleep(1.0)
                    continue
                if not batch:
                    continue
                last_ok: dict = {}
                blocked: set = set()
                entries = []  # (rec, parsed) 순서 보존
                for records in batch.values():
                    for rec in records:
                        if self._stop.is_set():
                            break
                        entries.append((rec, self._parse_kafka_python(rec)))
                oks = self._submit_parsed(entries)
                for (rec, parsed), ok in zip(entries, oks):
                    _advance_offset(
                        last_ok, blocked,
                        (rec.topic, rec.partition), rec.offset, ok)
                self._commit_kafka_python(consumer, last_ok)
        finally:
            try:
                consumer.close()
            except Exception:
                pass

    def _commit_kafka_python(self, consumer, last_ok: dict) -> None:
        """스풀 durable 커밋이 끝난 배치의 끝 offset만 전진 (lane 스레드 전용)."""
        if not last_ok:
            return
        try:
            from kafka import TopicPartition
            from kafka.structs import OffsetAndMetadata

            offsets = {}
            for (topic, part), off in last_ok.items():
                offsets[TopicPartition(topic, part)] = OffsetAndMetadata(
                    int(off) + 1, "")
            consumer.commit(offsets=offsets)
        except Exception:
            pass

    def _submit_parsed(self, entries) -> list:
        """entries[(raw, parsed)] -> ok 목록. parsed는 dict|True(독)|False(실패).

        배치 콜백(on_batch)이 있으면 레코드 dict들을 한 번에 제출해
        스풀 커밋을 배치로 묶는다. 없으면 기존 건별 콜백으로 폴백한다.
        """
        recs = [p for _raw, p in entries if isinstance(p, dict)]
        oks_by_id: dict = {}
        if recs:
            if self._on_batch is not None:
                try:
                    boks = self._on_batch(recs)
                except Exception as exc:
                    self.errors += 1
                    log.warning("kafka lane %s batch submit failed: %s: %s",
                                self.name, type(exc).__name__, exc)
                    boks = [False] * len(recs)
            else:
                boks = []
                for r in recs:
                    try:
                        boks.append(bool(self._cb(r)))
                    except Exception:
                        boks.append(False)
            for r, ok in zip(recs, boks):
                oks_by_id[id(r)] = bool(ok)
        return [bool(oks_by_id.get(id(p))) if isinstance(p, dict)
                else bool(p) for _raw, p in entries]

    def _handle_kafka_python(self, rec) -> bool:
        parsed = self._parse_kafka_python(rec)
        if isinstance(parsed, dict):
            return bool(self._cb(parsed))
        return bool(parsed)

    def _parse_kafka_python(self, rec):
        try:
            topic = getattr(rec, "topic", "")
            key = getattr(rec, "key", None)
            if isinstance(key, (bytes, bytearray)):
                try:
                    key = bytes(key).decode("utf-8")
                except Exception:
                    key = str(key)
            headers = {}
            for item in getattr(rec, "headers", None) or []:
                try:
                    k, v = item
                    headers[str(k)] = (
                        v.decode("utf-8") if isinstance(
                            v, (bytes, bytearray)) else v)
                except Exception:
                    continue
            body = _parse_json_bytes(getattr(rec, "value", b""))
            if body is None:
                # Poison record: DLQ-record it (evidence preserved) and
                # consume it so the offset can advance past it cleanly.
                self.errors += 1
                log.warning("kafka lane %s unparseable record %s/%s@%s (dlq)",
                            self.name, topic, getattr(rec, "partition", "?"),
                            getattr(rec, "offset", "?"))
                if self._on_parse_error is not None:
                    try:
                        self._on_parse_error(
                            topic, getattr(rec, "value", b""),
                            "unparseable JSON record")
                    except Exception:
                        pass
                return True
            self.received += 1
            _ts = getattr(rec, "timestamp", None)
            _sent_ms = _ts[1] if isinstance(_ts, tuple) else _ts
            return {"transport": "kafka", "topic": topic,
                    "key": key, "headers": headers,
                    "body": body,
                    "partition": getattr(rec, "partition"),
                    "offset": getattr(rec, "offset"),
                    "sent_at_ms": _sent_ms}
        except Exception as exc:
            self.errors += 1
            log.warning("kafka lane %s record handling failed (offset held): %s: %s",
                        self.name, type(exc).__name__, exc)
            return False

    # -- confluent-kafka --
    def _run_confluent(self) -> None:
        from confluent_kafka import Consumer, TopicPartition
        consumer = Consumer({
            "bootstrap.servers": self.host,
            "enable.auto.commit": False,
            # 안정 group (스풀 커밋 후 수동 커밋으로 재개 지점 유지)
            "group.id": os.getenv("RECEIVER_KAFKA_GROUP",
                                  "vantiq-receiver-fwd"),
        })
        try:
            parts: list = []
            for t in self.topics:
                try:
                    meta = consumer.list_topics(topic=t, timeout=5.0)
                    plist = sorted(meta.topics[t].partitions.keys())
                except Exception:
                    plist = []
                if not plist:
                    plist = [0, 1, 2]
                parts.extend(TopicPartition(t, p) for p in plist)
            try:
                committed = {(c.topic, c.partition): c.offset
                             for c in consumer.committed(parts, timeout=5.0)}
            except Exception:
                committed = {}
            for tp in parts:
                start = (-1 if _kafka_start_at_end()
                         else committed.get((tp.topic, tp.partition), -1))
                try:
                    if start is not None and start >= 0:
                        tp.offset = int(start)
                    else:
                        _low, high = consumer.get_watermark_offsets(
                            tp, timeout=5.0)
                        start = high
                        tp.offset = int(high)
                except Exception:
                    # -1(OFFSET_END): assign 시 끝 offset으로 해석된다.
                    start = -1
                    tp.offset = -1
                log.info("kafka lane %s start %s/%s offset=%s",
                         self.name, tp.topic, tp.partition, start)
            consumer.assign(parts)
            self.ready.set()
            log.info("kafka lane %s ready (%d partitions)", self.name,
                     len(parts))
            while not self._stop.is_set():
                try:
                    msgs = consumer.consume(self._batch_n, self._poll_s)
                except Exception as exc:
                    now = time.monotonic()
                    if now - self._last_poll_error_log > 30.0:
                        self._last_poll_error_log = now
                        self.errors += 1
                        log.warning("kafka lane %s consume error (throttled): %s: %s",
                                    self.name, type(exc).__name__, exc)
                    time.sleep(1.0)
                    continue
                last_ok: dict = {}
                blocked: set = set()
                entries = []
                for m in msgs or []:
                    if m is None:
                        continue
                    try:
                        if m.error() is not None:
                            continue
                    except Exception:
                        pass
                    entries.append((m, self._parse_confluent(m)))
                oks = self._submit_parsed(entries)
                for (m, _p), ok in zip(entries, oks):
                    try:
                        _advance_offset(last_ok, blocked,
                                        (m.topic(), m.partition()),
                                        m.offset(), ok)
                    except Exception:
                        pass
                self._commit_confluent(consumer, last_ok)
        finally:
            try:
                consumer.close()
            except Exception:
                pass

    def _commit_confluent(self, consumer, last_ok: dict) -> None:
        """스풀 durable 커밋이 끝난 배치의 끝 offset만 전진 (lane 스레드 전용)."""
        if not last_ok:
            return
        try:
            from confluent_kafka import TopicPartition

            offsets = [TopicPartition(t, p, int(o) + 1)
                       for (t, p), o in last_ok.items()]
            consumer.commit(offsets=offsets, async_=False)
        except Exception:
            pass

    def _handle_confluent(self, m) -> bool:
        parsed = self._parse_confluent(m)
        if isinstance(parsed, dict):
            return bool(self._cb(parsed))
        return bool(parsed)

    def _parse_confluent(self, m):
        try:
            rec = _parse_confluent_record(m)
        except Exception as exc:
            self.errors += 1
            log.warning("kafka lane %s record handling failed (offset held): %s: %s",
                        self.name, type(exc).__name__, exc)
            return False
        if rec is None:
            self.errors += 1
            log.warning("kafka lane %s unparseable record %s/%s@%s (dlq)",
                        self.name, m.topic(), m.partition(), m.offset())
            if self._on_parse_error is not None:
                try:
                    self._on_parse_error(
                        m.topic(), m.value(), "unparseable JSON record")
                except Exception:
                    pass
            return True
        self.received += 1
        return rec


def _mqtt_worker_main(cfg, out_q, ack_conn) -> None:
    """MQTT 전용 워커 프로세스: 네트워크 스레드와 배치 워커를 소유한다.

    메인 프로세스로 배치(records)를 넘기고, 스풀 커밋 ACK를 받은 뒤에만
    PUBACK를 보낸다 (수동 ACK). manual_ack를 지원하지 않는 paho면
    인박스 done 이벤트 대기 방식으로 폴백한다.
    """
    import paho.mqtt.client as mqtt

    wid = int(cfg.get("worker_id", 0) or 0)
    share_group = str(cfg.get("share_group") or "")
    sub_filter = (f"$share/{share_group}/{cfg['topic_filter']}"
                  if share_group else cfg["topic_filter"])
    inbox: queue.Queue = queue.Queue(maxsize=100000)
    client = None
    manual = False
    # MQTT5는 생성자에 clean_session을 받지 않는다 (connect의 clean_start로 결정).
    for proto, with_clean in ((mqtt.MQTTv5, False), (mqtt.MQTTv311, True)):
        for use_manual in (True, False):
            kw = dict(protocol=proto)
            if with_clean:
                kw["clean_session"] = cfg["clean_session"]
            if use_manual:
                kw["manual_ack"] = True
            try:
                try:
                    client = mqtt.Client(
                        mqtt.CallbackAPIVersion.VERSION2, cfg["client_id"], **kw)
                except Exception:
                    client = mqtt.Client(cfg["client_id"], **kw)
                manual = use_manual
                break
            except Exception:
                client = None
                continue
        if client is not None:
            break
    if client is None:
        out_q.put(("fatal", wid, "no mqtt client"))
        return
    if manual:
        try:
            client.max_inflight_messages_set(1000)
        except Exception:
            pass

    def _ack(mid, qos):
        if manual and mid is not None and int(qos or 0) >= 1:
            try:
                client.ack(mid, int(qos))
            except Exception:
                pass

    def on_message(cl, userdata, msg):
        topic = msg.topic
        if isinstance(topic, (bytes, bytearray)):
            topic = bytes(topic).decode("utf-8", "ignore")
        props: dict = {}
        user = getattr(getattr(msg, "properties", None), "UserProperty", None)
        if isinstance(user, dict):
            props = dict(user)
        elif isinstance(user, (list, tuple)):
            for item in user:
                try:
                    k, v = item
                    props[str(k)] = v
                except Exception:
                    continue
        body = _parse_json_bytes(msg.payload)
        if body is None:
            log.warning("mqtt worker unparseable message on %s (dlq)", topic)
            _ack(getattr(msg, "mid", None), getattr(msg, "qos", 1))
            return
        rec = {"transport": "mqtt", "topic": topic, "key": None,
               "headers": props, "body": body,
               "_mid": getattr(msg, "mid", None),
               "_qos": getattr(msg, "qos", 1),
               "_done": threading.Event()}
        while True:
            try:
                inbox.put(rec, timeout=1.0)
                break
            except queue.Full:
                continue
        if not manual:
            rec["_done"].wait(timeout=25.0)

    def on_connect(cl, userdata, flags, rc, *args):
        try:
            cl.subscribe(sub_filter, qos=1)
        except Exception:
            pass

    def on_subscribe(cl, userdata, mid, *args):
        out_q.put(("ready", wid))

    def worker():
        seq = 0
        while True:
            try:
                first = inbox.get(timeout=0.5)
            except queue.Empty:
                continue
            batch = [first]
            while len(batch) < 500:
                try:
                    batch.append(inbox.get_nowait())
                except queue.Empty:
                    break
            recs = [{"transport": "mqtt", "topic": r["topic"], "key": None,
                     "headers": r["headers"], "body": r["body"],
                     "sent_at_ms": None} for r in batch]
            metas = [(r.get("_mid"), r.get("_qos")) for r in batch]
            out_q.put(("batch", wid, seq, recs, metas))
            if manual:
                try:
                    _aseq, oks = ack_conn.recv()
                except EOFError:
                    return
                for (mid, qos), ok in zip(metas, oks or []):
                    if ok:
                        _ack(mid, qos)
            else:
                for r in batch:
                    r["_done"].set()
            seq += 1
            for _r in batch:
                try:
                    inbox.task_done()
                except Exception:
                    pass

    client.on_message = on_message
    client.on_connect = on_connect
    client.on_subscribe = on_subscribe
    threading.Thread(target=worker, daemon=True,
                     name="mqtt-worker-batch").start()
    while True:
        try:
            try:
                client.connect(cfg["host"], cfg["port"], keepalive=30,
                               clean_start=bool(cfg["clean_session"]))
            except TypeError:
                client.connect(cfg["host"], cfg["port"], keepalive=30)
            client.loop_forever()
        except Exception:
            time.sleep(3.0)


# --------------------------------------------------------------------------
# MQTT lane (paho, QoS1, SUBACK 대기)
# --------------------------------------------------------------------------
class MqttLane:
    def __init__(self, host: str, port: int, topic_filter: str, on_record,
                 name: str = "mqtt", on_parse_error=None,
                 on_batch=None) -> None:
        self.host = host
        self.port = port
        self.filter = topic_filter
        self._cb = on_record
        self._on_batch = on_batch
        self._on_parse_error = on_parse_error
        self.name = name
        self.ready = threading.Event()
        self.received = 0
        self.errors = 0
        self._stop = threading.Event()
        self._client = None
        self._sub_mid = None
        # paho network thread must never block on spool commit: the
        # callback only enqueues; a worker thread owns cb+spool.
        self._inbox: queue.Queue = queue.Queue(maxsize=10000)
        self._worker = None
        self._manual_ack = False
        self.dropped_queue_full = 0
        self._mp_procs_list: list = []
        self._mp_conns: dict = {}
        self._mp_out_q = None
        self._mp_total = 0
        self._mp_ready_ids: set = set()

    def start(self) -> None:
        if _mqtt_worker_enabled():
            try:
                if self._start_mp():
                    self._worker = threading.Thread(
                        target=self._run_mp_intake, daemon=True,
                        name=f"lane-{self.name}-intake")
                    self._worker.start()
                    return
            except Exception as exc:
                log.warning("mqtt lane %s mp start failed, in-process fallback: %s",
                            self.name, exc)
                self._stop_mp()
        self._worker = threading.Thread(
            target=self._worker_loop, daemon=True,
            name=f"lane-{self.name}-worker")
        self._worker.start()
        threading.Thread(target=self._run, daemon=True,
                         name=f"lane-{self.name}").start()

    def _start_mp(self) -> bool:
        import multiprocessing as _mp

        try:
            n = int(os.getenv("RECEIVER_MQTT_PROCS", "1") or 1)
        except Exception:
            n = 1
        n = max(1, n)
        base_client_id = os.getenv(
            "RECEIVER_MQTT_CLIENT_ID", "vantiq-receiver-fwd-mqtt")
        # 워커가 여럿이면 $share 공유 구독으로 브로커가 각 메시지를
        # 정확히 한 워커에만 전달한다 (중복 수신 없음). 그룹명은 레인별로
        # 나눠 시험1/시험2 레인이 서로 간섭하지 않게 한다.
        share_group = ("".join(
            ch if (ch.isalnum() or ch in "-_") else "-"
            for ch in self.name) if n > 1 else "")
        ctx = _mp.get_context("spawn")
        out_q = ctx.Queue()
        for wid in range(n):
            parent_conn, child_conn = ctx.Pipe(duplex=True)
            cfg = {"host": self.host, "port": self.port,
                   "topic_filter": self.filter,
                   "share_group": share_group,
                   "worker_id": wid,
                   "client_id": (f"{base_client_id}-{wid}" if n > 1
                                 else base_client_id),
                   "clean_session": _mqtt_clean_session()}
            proc = ctx.Process(target=_mqtt_worker_main,
                               args=(cfg, out_q, child_conn), daemon=True)
            proc.start()
            self._mp_procs_list.append((proc, parent_conn))
            self._mp_conns[wid] = parent_conn
            log.info("mqtt lane %s worker %d process=%s",
                     self.name, wid, proc.pid)
        if not self._mp_procs_list:
            return False
        self._mp_out_q = out_q
        self._mp_total = len(self._mp_procs_list)
        self._mp_ready_ids = set()
        return True

    def _stop_mp(self) -> None:
        procs = self._mp_procs_list
        self._mp_procs_list = []
        self._mp_conns = {}
        self._mp_out_q = None
        self._mp_total = 0
        self._mp_ready_ids = set()
        for proc, _conn in procs:
            try:
                if proc.is_alive():
                    proc.terminate()
            except Exception:
                pass
        for proc, _conn in procs:
            try:
                proc.join(timeout=3.0)
                if proc.is_alive():
                    proc.kill()
                    proc.join(timeout=2.0)
            except Exception:
                pass

    def _run_mp_intake(self) -> None:
        while not self._stop.is_set():
            try:
                item = self._mp_out_q.get(timeout=0.5)
            except Exception:
                if self._mp_procs_list and all(
                        not p.is_alive() for p, _c in self._mp_procs_list):
                    log.error("mqtt lane %s all mp workers died", self.name)
                    break
                continue
            kind = item[0]
            if kind == "ready":
                self._mp_ready_ids.add(item[1])
                if len(self._mp_ready_ids) >= self._mp_total:
                    self.ready.set()
                    log.info("mqtt lane %s SUBACK ok (filter=%s, workers=%d)",
                             self.name, self.filter, self._mp_total)
                continue
            if kind == "fatal":
                self.errors += 1
                log.error("mqtt lane %s worker %s fatal: %s",
                          self.name, item[1], item[2])
                continue
            _kind, wid, seq, recs, _metas = item
            self.received += len(recs)
            try:
                if self._on_batch is not None:
                    oks = self._on_batch(recs)
                else:
                    oks = [bool(self._cb(r)) for r in recs]
            except Exception as exc:
                self.errors += 1
                log.warning("mqtt lane %s batch handling failed: %s: %s",
                            self.name, type(exc).__name__, exc)
                oks = [False] * len(recs)
            conn = self._mp_conns.get(wid)
            if conn is not None:
                try:
                    conn.send((seq, [bool(o) for o in oks]))
                except Exception:
                    pass

    def stop(self, timeout: float = 5.0) -> None:
        self._stop.set()
        try:
            if self._client is not None:
                self._client.disconnect()
        except Exception:
            pass
        try:
            if self._worker is not None:
                self._worker.join(timeout=max(float(timeout or 0.0), 0.0))
        except Exception:
            pass
        self._stop_mp()

    def _worker_loop(self) -> None:
        while not self._stop.is_set() or not self._inbox.empty():
            try:
                first = self._inbox.get(timeout=0.2)
            except queue.Empty:
                continue
            batch = [first]
            while len(batch) < 500:
                try:
                    batch.append(self._inbox.get_nowait())
                except queue.Empty:
                    break
            oks = None
            try:
                if self._on_batch is not None:
                    res = self._on_batch(batch)
                    oks = list(res) if isinstance(res, (list, tuple)) else None
                else:
                    oks = []
                    for rec in batch:
                        try:
                            oks.append(bool(self._cb(rec)))
                        except Exception as exc:
                            self.errors += 1
                            log.warning("mqtt lane %s record handling failed: %s: %s",
                                        self.name, type(exc).__name__, exc)
                            oks.append(False)
            except Exception as exc:
                self.errors += 1
                log.warning("mqtt lane %s batch handling failed: %s: %s",
                            self.name, type(exc).__name__, exc)
                oks = None
            finally:
                for idx, rec in enumerate(batch):
                    # 수동 ACK: 배치 처리가 성공한 레코드만 발행자에게 확인한다.
                    # 실패분은 ACK하지 않아 브로커가 재전송한다 (무손실 유지).
                    if self._manual_ack and isinstance(rec, dict) \
                            and oks is not None and idx < len(oks) and oks[idx]:
                        self._ack_rec(rec)
                    done = rec.get("_done") if isinstance(rec, dict) else None
                    if done is not None:
                        done.set()
                    try:
                        self._inbox.task_done()
                    except Exception:
                        pass

    def _make_client(self):
        import paho.mqtt.client as mqtt
        # 고정 client id + persistent session: 브로커가 오프라인 중에도
        # QoS1 메시지를 세션 큐에 쌓아 재접속 시 재전송한다 (무손실).
        # RECEIVER_MQTT_CLEAN_SESSION=1 이면 새 세션으로 붙어 이전 회차의
        # 세션 큐를 이어받지 않는다.
        clean = _mqtt_clean_session()
        cid = os.getenv("RECEIVER_MQTT_CLIENT_ID",
                        "vantiq-receiver-fwd-mqtt")
        # MQTT5 우선 (사용자 속성 run-id), 실패하면 v311 폴백.
        # manual_ack=True면 PUBACK를 워커가 스풀 커밋 뒤에 보내므로
        # 네트워크 스레드가 건마다 대기하지 않는다 (처리량 병목 제거).
        # 지원하지 않는 paho면 수동 ACK 없이 기존 done-wait 방식으로 폴백한다.
        for proto in (getattr(mqtt, "MQTTv5", None), mqtt.MQTTv311):
            if proto is None:
                continue
            for use_manual in (True, False):
                # MQTT5 생성자는 clean_session을 받지 않는다 (clean_start로 결정).
                kw = dict(protocol=proto)
                if proto != getattr(mqtt, "MQTTv5", None):
                    kw["clean_session"] = clean
                if use_manual:
                    kw["manual_ack"] = True
                try:
                    try:
                        client = mqtt.Client(
                            mqtt.CallbackAPIVersion.VERSION2, cid, **kw)
                    except Exception:
                        client = mqtt.Client(cid, **kw)
                    if use_manual:
                        # 기본 인플라이트 윈도우(20)로는 배치 ACK 주기에 묶여
                        # 수신이 ~수백 건/s로 제한된다. 브로커 한도(1000)에 맞춰 올린다.
                        try:
                            client.max_inflight_messages_set(1000)
                        except Exception:
                            pass
                    return client, proto == getattr(mqtt, "MQTTv5", None), use_manual
                except Exception:
                    continue
        raise RuntimeError("no mqtt client")

    def _ack_rec(self, rec: dict) -> None:
        mid = rec.get("_mid")
        qos = int(rec.get("_qos") or 0)
        client = rec.get("_client") or self._client
        if mid is None or qos < 1 or client is None:
            return
        try:
            client.ack(mid, qos)
        except Exception:
            pass

    def _run(self) -> None:
        while not self._stop.is_set():
            try:
                self._run_once()
            except Exception as exc:
                self.errors += 1
                log.warning("mqtt lane %s connection loop failed (retrying): %s: %s",
                            self.name, type(exc).__name__, exc)
            if not self._stop.is_set():
                time.sleep(3.0)  # 재접속 백오프 (판단·채점과 무관)

    def _run_once(self) -> None:
        client, _is_v5, manual = self._make_client()
        self._manual_ack = manual
        self._client = client
        client.on_connect = self._on_connect
        client.on_subscribe = self._on_subscribe
        client.on_message = self._on_message
        client.on_disconnect = self._on_disconnect
        try:
            if _is_v5:
                client.connect(self.host, self.port, keepalive=30,
                               clean_start=_mqtt_clean_session())
            else:
                client.connect(self.host, self.port, keepalive=30)
        except TypeError:
            client.connect(self.host, self.port, keepalive=30)
        client.loop_forever()

    def _on_connect(self, client, userdata, flags, rc, *args) -> None:
        try:
            res, mid = client.subscribe(self.filter, qos=1)
            if res == 0:
                self._sub_mid = mid
        except Exception:
            pass

    def _on_subscribe(self, client, userdata, mid, *args) -> None:
        # SUBACK 확인 (11.1절 Ready 조건)
        if self._sub_mid is None or mid == self._sub_mid:
            self.ready.set()
            log.info("mqtt lane %s SUBACK ok (filter=%s)",
                     self.name, self.filter)

    def _on_disconnect(self, client, userdata, *args) -> None:
        self.ready.clear()

    def _on_message(self, client, userdata, msg) -> None:
        try:
            topic = msg.topic
            if isinstance(topic, (bytes, bytearray)):
                topic = bytes(topic).decode("utf-8", "ignore")
            props: dict = {}
            user = getattr(getattr(msg, "properties", None),
                           "UserProperty", None)
            if isinstance(user, dict):
                props = dict(user)
            elif isinstance(user, (list, tuple)):
                for item in user:
                    try:
                        k, v = item
                        props[str(k)] = v
                    except Exception:
                        continue
            body = _parse_json_bytes(msg.payload)
            if body is None:
                self.errors += 1
                log.warning("mqtt lane %s unparseable message on %s (dlq)",
                            self.name, topic)
                if self._on_parse_error is not None:
                    try:
                        self._on_parse_error(
                            topic, msg.payload, "unparseable JSON message")
                    except Exception:
                        pass
                if self._manual_ack:
                    # DLQ로 기록해 의도적으로 소비했으므로 ACK해 inflight를 비운다.
                    self._ack_rec({"_mid": getattr(msg, "mid", None),
                                   "_qos": getattr(msg, "qos", 1),
                                   "_client": client})
                return
            self.received += 1
            done = threading.Event()
            rec = {"transport": "mqtt", "topic": topic, "key": None,
                   "headers": props, "body": body, "_done": done,
                   "_mid": getattr(msg, "mid", None),
                   "_qos": getattr(msg, "qos", 1), "_client": client}
            put_ok = False
            # Worker owns spool commit. Manual ACK 모드에서는 큐에 넣고
            # 바로 복귀해 PUBACK는 워커가 스풀 커밋 뒤에 보낸다.
            # 폴백 모드에서는 이 스레드가 완료를 기다린다 (bounded
            # well under the 30s keepalive) so QoS1 PUBACK still follows
            # durable spool in the normal path.
            while not self._stop.is_set():
                try:
                    self._inbox.put(rec, timeout=1.0)
                    put_ok = True
                    break
                except queue.Full:
                    self.dropped_queue_full += 1
                    log.warning("mqtt lane %s inbox full, holding callback",
                                self.name)
                    continue
            if not put_ok:
                return
            if self._manual_ack:
                return
            if not done.wait(timeout=25.0):
                log.warning(
                    "mqtt lane %s spool wait timed out on %s; PUBACK "
                    "proceeding (message remains queued)", self.name, topic)
        except Exception as exc:
            self.errors += 1
            log.warning("mqtt lane %s message callback failed: %s: %s",
                        self.name, type(exc).__name__, exc)


# --------------------------------------------------------------------------
# LaneManager: 시험별 lane 기동·정지·Ready
# --------------------------------------------------------------------------
def _split_host(url_or_host: str, default_port: int) -> tuple:
    s = (url_or_host or "").strip()
    if "://" in s:
        s = s.split("://", 1)[1]
    if ":" in s:
        h, p = s.rsplit(":", 1)
        try:
            return h or "localhost", int(p)
        except ValueError:
            pass
    return s or "localhost", default_port


class LaneManager:
    """시험별 broker lane 집합. open_run 때 start(test), 종료 때 stop."""

    def __init__(self, forwarder, activity_cb=None) -> None:
        self._fwd = forwarder
        self._touch = activity_cb or (lambda: None)
        self._lanes: list = []
        self.test: int | None = None
        self.mqtt_dropped_topic = 0

    def _on_parse_record(self, topic, raw, reason) -> None:
        """Poison broker record -> forwarder DLQ evidence (counted)."""
        try:
            t = str(topic or "")
            if t == EVENTS_TOPIC or "events" in t:
                kind = "event"
            elif self.test == 2:
                kind = "report"
            else:
                kind = "signal"
            note = getattr(self._fwd, "note_dlq", None)
            if callable(note):
                note(kind, raw, str(reason or "unparseable"))
        except Exception:
            pass

    # -- framing: broker 기록 → forwarder 제출 (스풀 durable까지 블로킹) --
    def _cb_telemetry(self, rec: dict) -> bool:
        try:
            headers = dict(rec.get("headers") or {})
            body = rec.get("body") or {}
            if isinstance(body.get("RunId"), str) and (
                    "run-id" not in headers and "X-Run-Id" not in headers):
                headers["run-id"] = body["RunId"]
            transport = str(rec.get("transport", "kafka")).upper()
            ok = self._fwd.submit_signal(
                body, headers, transport,
                sent_at_ms=rec.get("sent_at_ms"))
            self._touch()
            return bool(ok)
        except Exception:
            return False

    def _cb_report_or_event(self, rec: dict) -> bool:
        try:
            topic = str(rec.get("topic", ""))
            headers = dict(rec.get("headers") or {})
            body = rec.get("body") or {}
            if isinstance(body.get("RunId"), str) and (
                    "run-id" not in headers and "X-Run-Id" not in headers):
                headers["run-id"] = body["RunId"]
            if topic == EVENTS_TOPIC or "events" in topic:
                ok = self._fwd.submit_event(body)
            else:
                transport = str(rec.get("transport", "kafka")).upper()
                ok = self._fwd.submit_report(
                    body, headers, transport,
                    sent_at_ms=rec.get("sent_at_ms"))
            self._touch()
            return bool(ok)
        except Exception:
            return False

    def _mqtt_topic_ok(self, topic: str) -> bool:
        # fab/<구역>/<유형>/<설비>/telemetry (5seg) 또는
        # rep/<구역>/<유형>/<설비> (4seg). 설비ID는 parts[3] (공통).
        parts = str(topic).split("/")
        if len(parts) == 5 and parts[0] == "fab" and parts[4] == "telemetry":
            return True
        return len(parts) == 4 and parts[0] == "rep"

    def _cb_mqtt(self, rec: dict, test: int) -> bool:
        if not self._mqtt_topic_ok(str(rec.get("topic", ""))):
            # 소비한 것으로 간주하되 버린 사실을 센다 (무로그 drop 금지)
            self.mqtt_dropped_topic += 1
            log.warning("mqtt lane dropped unroutable topic %s (counted)",
                        rec.get("topic"))
            return True
        if test == 1:
            return self._cb_telemetry(rec)
        return self._cb_report_or_event(rec)

    def _cb_telemetry_batch(self, recs: list) -> list:
        """Kafka/MQTT 배치 표본을 스풀 커밋 1회로 제출한다."""
        items = []
        for rec in recs:
            transport = str(rec.get("transport", "kafka")).upper()
            items.append((rec.get("body"), rec.get("headers") or {},
                          transport, rec.get("sent_at_ms")))
        oks = self._fwd.submit_signals_batch(items)
        self._touch()
        return [bool(ok) for ok in oks]

    def _cb_mqtt_batch(self, recs: list, test: int) -> list:
        if int(test) != 1:
            return [bool(self._cb_mqtt(rec, test)) for rec in recs]
        oks = [True] * len(recs)
        kept = []
        for idx, rec in enumerate(recs):
            if not self._mqtt_topic_ok(str(rec.get("topic", ""))):
                self.mqtt_dropped_topic += 1
                log.warning("mqtt lane dropped unroutable topic %s (counted)",
                            rec.get("topic"))
                continue
            kept.append((idx, rec))
        if kept:
            boks = self._cb_telemetry_batch([rec for _i, rec in kept])
            for (idx, _rec), ok in zip(kept, boks):
                oks[idx] = bool(ok)
        return oks

    # -- 기동 --
    def start(self, test: int) -> None:
        self.stop()
        self.test = test
        if test == 1:
            sender = os.getenv("SENDER", "192.168.0.169")
            self._lanes = [
                KafkaLane(f"{sender}:9092", telemetry_topics(),
                          self._cb_telemetry, name="t1-kafka",
                          on_parse_error=self._on_parse_record,
                          on_batch=self._cb_telemetry_batch),
                MqttLane(*_split_host(os.getenv("MQTT_BROKER_URL",
                                                f"{sender}:1883"), 1883),
                         "fab/#", lambda r: self._cb_mqtt(r, 1),
                         name="t1-mqtt",
                         on_parse_error=self._on_parse_record,
                         on_batch=lambda recs: self._cb_mqtt_batch(recs, 1)),
            ]
        else:
            edge = os.getenv("EDGE", "192.168.0.150")
            topics = report_topics() + [EVENTS_TOPIC]
            self._lanes = [
                KafkaLane(f"{edge}:9092", topics, self._cb_report_or_event,
                          discover_partitions=True, name="t2-kafka",
                          on_parse_error=self._on_parse_record),
                MqttLane(*_split_host(os.getenv("VANTIQ_MQTT_BROKER_URL",
                                                f"{edge}:1883"), 1883),
                         "rep/#", lambda r: self._cb_mqtt(r, 2),
                         name="t2-mqtt",
                         on_parse_error=self._on_parse_record,
                         on_batch=lambda recs: self._cb_mqtt_batch(recs, 2)),
            ]
        for lane in self._lanes:
            try:
                lane.start()
            except Exception as exc:
                log.error("lane %s start failed: %s: %s",
                          getattr(lane, "name", "?"),
                          type(exc).__name__, exc)
                continue

    def stop(self) -> None:
        for lane in self._lanes:
            try:
                lane.stop()
            except Exception:
                continue
        self._lanes = []
        self.test = None

    def readiness(self, timeout_s: float = 30.0) -> dict:
        """11.1절 Ready: Kafka 할당 + MQTT SUBACK (+REST 상시 True)."""
        deadline = time.monotonic() + max(float(timeout_s or 30.0), 1.0)
        kafka_ok = mqtt_ok = False
        while time.monotonic() < deadline:
            klanes = [l for l in self._lanes if isinstance(l, KafkaLane)]
            mlanes = [l for l in self._lanes if isinstance(l, MqttLane)]
            if not klanes or not mlanes:
                # No lanes (start failed / stopped): never vacuously ready.
                return {"kafka": False, "mqtt": False, "rest": True,
                        "ready": False}
            kafka_ok = all(l.ready.is_set() for l in klanes)
            mqtt_ok = all(l.ready.is_set() for l in mlanes)
            if kafka_ok and mqtt_ok:
                break
            time.sleep(0.2)
        return {"kafka": kafka_ok, "mqtt": mqtt_ok, "rest": True,
                "ready": bool(kafka_ok and mqtt_ok)}

    def stats(self) -> dict:
        out = {}
        for l in self._lanes:
            try:
                ready = bool(l.ready.is_set())
            except Exception:
                ready = False
            out[getattr(l, "name", "?")] = {
                "received": getattr(l, "received", 0),
                "errors": getattr(l, "errors", 0), "ready": ready,
                "dropped_topic": int(getattr(l, "mqtt_dropped_topic", 0)
                                     if isinstance(l, MqttLane) else 0),
                "queue_full": int(getattr(l, "dropped_queue_full", 0) or 0)}
        out["_mqtt_dropped_topic"] = self.mqtt_dropped_topic
        return out
