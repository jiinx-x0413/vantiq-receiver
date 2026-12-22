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
import os
import threading
import time
import uuid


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


# --------------------------------------------------------------------------
# Kafka lane (동기 스레드)
# --------------------------------------------------------------------------
class KafkaLane:
    """한 broker의 topic 묶음 1개. events topic이면 partition 런타임 발견."""

    def __init__(self, host: str, topics: list, on_record,
                 discover_partitions: bool = False,
                 poll_s: float = 0.5, batch_n: int = 1000,
                 name: str = "kafka") -> None:
        self.host = host
        self.topics = list(topics)
        self._cb = on_record
        self._discover = discover_partitions
        self._poll_s = poll_s
        self._batch_n = batch_n
        self.name = name
        self.ready = threading.Event()
        self.received = 0
        self.errors = 0
        self._stop = threading.Event()
        self._thread = None

    def start(self) -> None:
        self._thread = threading.Thread(target=self._run, daemon=True,
                                        name=f"lane-{self.name}")
        self._thread.start()

    def stop(self, timeout: float = 5.0) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=timeout)

    def _run(self) -> None:
        try:
            if kafka_client_kind() == "confluent":
                self._run_confluent()
            else:
                self._run_kafka_python()
        except Exception:
            self.errors += 1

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
            api_version_auto_timeout_ms=5000,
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
                try:
                    committed = consumer.committed(tp)
                    if committed is not None and committed.offset >= 0:
                        consumer.seek(tp, committed.offset)
                        done = True
                except Exception:
                    pass
                if not done:
                    try:
                        consumer.seek(tp, ends.get(tp, 0))
                    except Exception:
                        continue
            self.ready.set()
            while not self._stop.is_set():
                try:
                    batch = consumer.poll(
                        timeout_ms=int(self._poll_s * 1000) or 500,
                        max_records=self._batch_n)
                except Exception:
                    time.sleep(1.0)
                    continue
                if not batch:
                    continue
                last_ok: dict = {}
                for records in batch.values():
                    for rec in records:
                        if self._stop.is_set():
                            break
                        if self._handle_kafka_python(rec):
                            last_ok[(rec.topic, rec.partition)] = rec.offset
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

    def _handle_kafka_python(self, rec) -> bool:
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
                return False
            self.received += 1
            _ts = getattr(rec, "timestamp", None)
            _sent_ms = _ts[1] if isinstance(_ts, tuple) else _ts
            return bool(self._cb({"transport": "kafka", "topic": topic,
                                  "key": key, "headers": headers,
                                  "body": body,
                                  "partition": getattr(rec, "partition"),
                                  "offset": getattr(rec, "offset"),
                                  "sent_at_ms": _sent_ms}))
        except Exception:
            self.errors += 1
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
            consumer.assign(parts)
            try:
                committed = {(c.topic, c.partition): c.offset
                             for c in consumer.committed(parts, timeout=5.0)}
            except Exception:
                committed = {}
            for tp in parts:
                try:
                    start = committed.get((tp.topic, tp.partition), -1)
                    if start is not None and start >= 0:
                        consumer.seek(tp, start)
                    else:
                        _low, high = consumer.get_watermark_offsets(
                            tp, timeout=5.0)
                        consumer.seek(tp, high)
                except Exception:
                    continue
            self.ready.set()
            while not self._stop.is_set():
                try:
                    msgs = consumer.consume(self._batch_n, self._poll_s)
                except Exception:
                    time.sleep(1.0)
                    continue
                last_ok: dict = {}
                for m in msgs or []:
                    if m is None:
                        continue
                    try:
                        if m.error() is not None:
                            continue
                    except Exception:
                        pass
                    if self._handle_confluent(m):
                        try:
                            last_ok[(m.topic(), m.partition())] = m.offset()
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
        try:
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
                return False
            topic = m.topic()
            if isinstance(topic, (bytes, bytearray)):
                topic = topic.decode("utf-8", "ignore")
            self.received += 1
            try:
                _sent_ms = m.timestamp()[1]
            except Exception:
                _sent_ms = None
            return bool(self._cb({"transport": "kafka", "topic": topic,
                                  "key": key, "headers": headers,
                                  "body": body,
                                  "partition": m.partition(),
                                  "offset": m.offset(),
                                  "sent_at_ms": _sent_ms}))
        except Exception:
            self.errors += 1
            return False


# --------------------------------------------------------------------------
# MQTT lane (paho, QoS1, SUBACK 대기)
# --------------------------------------------------------------------------
class MqttLane:
    def __init__(self, host: str, port: int, topic_filter: str, on_record,
                 name: str = "mqtt") -> None:
        self.host = host
        self.port = port
        self.filter = topic_filter
        self._cb = on_record
        self.name = name
        self.ready = threading.Event()
        self.received = 0
        self.errors = 0
        self._stop = threading.Event()
        self._client = None
        self._sub_mid = None

    def start(self) -> None:
        threading.Thread(target=self._run, daemon=True,
                         name=f"lane-{self.name}").start()

    def stop(self, timeout: float = 5.0) -> None:
        self._stop.set()
        try:
            if self._client is not None:
                self._client.disconnect()
        except Exception:
            pass

    def _make_client(self):
        import paho.mqtt.client as mqtt
        # 고정 client id + persistent session: 브로커가 오프라인 중에도
        # QoS1 메시지를 세션 큐에 쌓아 재접속 시 재전송한다 (무손실).
        cid = os.getenv("RECEIVER_MQTT_CLIENT_ID",
                        "vantiq-receiver-fwd-mqtt")
        # MQTT5 우선 (사용자 속성 run-id), 실패하면 v311 폴백
        for proto in (getattr(mqtt, "MQTTv5", None), mqtt.MQTTv311):
            if proto is None:
                continue
            try:
                try:
                    client = mqtt.Client(
                        mqtt.CallbackAPIVersion.VERSION2, cid,
                        protocol=proto, clean_session=False)
                except Exception:
                    client = mqtt.Client(cid, protocol=proto,
                                         clean_session=False)
                return client, proto == getattr(mqtt, "MQTTv5", None)
            except Exception:
                continue
        raise RuntimeError("no mqtt client")

    def _run(self) -> None:
        while not self._stop.is_set():
            try:
                self._run_once()
            except Exception:
                self.errors += 1
            if not self._stop.is_set():
                time.sleep(3.0)  # 재접속 백오프 (판단·채점과 무관)

    def _run_once(self) -> None:
        client, _is_v5 = self._make_client()
        self._client = client
        client.on_connect = self._on_connect
        client.on_subscribe = self._on_subscribe
        client.on_message = self._on_message
        client.on_disconnect = self._on_disconnect
        try:
            if _is_v5:
                client.connect(self.host, self.port, keepalive=30,
                               clean_start=False)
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
                return
            self.received += 1
            self._cb({"transport": "mqtt", "topic": topic, "key": None,
                      "headers": props, "body": body})
        except Exception:
            self.errors += 1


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
            return True  # 소비한 것으로 간주 (라우팅 불가 토픽은 버림)
        if test == 1:
            return self._cb_telemetry(rec)
        return self._cb_report_or_event(rec)

    # -- 기동 --
    def start(self, test: int) -> None:
        self.stop()
        self.test = test
        if test == 1:
            sender = os.getenv("SENDER", "192.168.0.11")
            self._lanes = [
                KafkaLane(f"{sender}:9092", telemetry_topics(),
                          self._cb_telemetry, name="t1-kafka"),
                MqttLane(*_split_host(os.getenv("MQTT_BROKER_URL",
                                                f"{sender}:1883"), 1883),
                         "fab/#", lambda r: self._cb_mqtt(r, 1),
                         name="t1-mqtt"),
            ]
        else:
            edge = os.getenv("EDGE", "192.168.0.13")
            topics = report_topics() + [EVENTS_TOPIC]
            self._lanes = [
                KafkaLane(f"{edge}:9092", topics, self._cb_report_or_event,
                          discover_partitions=True, name="t2-kafka"),
                MqttLane(*_split_host(os.getenv("VANTIQ_MQTT_BROKER_URL",
                                                f"{edge}:1883"), 1883),
                         "rep/#", lambda r: self._cb_mqtt(r, 2),
                         name="t2-mqtt"),
            ]
        for lane in self._lanes:
            try:
                lane.start()
            except Exception:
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
            kafka_ok = all(l.ready.is_set() for l in klanes) if klanes else True
            mqtt_ok = all(l.ready.is_set() for l in mlanes) if mlanes else True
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
                "errors": getattr(l, "errors", 0), "ready": ready}
        return out
