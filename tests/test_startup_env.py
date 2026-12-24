"""Startup env loading + kafka-python consumer construction (3.0.x compat)."""

from __future__ import annotations

import os
import sys
import types

import pytest

import main as main_mod
from app.services.receiver2.broker_lanes import KafkaLane, MqttLane


def test_dotenv_setdefault(tmp_path, monkeypatch):
    env_file = tmp_path / ".env"
    env_file.write_text(
        "# comment\n\nEXISTING=from_file\nNEWKEY=from_file\nBADLINE\n",
        encoding="utf-8")
    monkeypatch.setenv("EXISTING", "from_env")
    monkeypatch.delenv("NEWKEY", raising=False)
    main_mod._load_dotenv_setdefault(env_file)
    assert os.environ["EXISTING"] == "from_env"  # real env wins
    assert os.environ["NEWKEY"] == "from_file"


class _TP:
    def __init__(self, topic, partition, offset=-1001):
        self.topic, self.partition, self.offset = topic, partition, offset


def test_kafka_python_consumer_kwargs_accepted(monkeypatch):
    captured = {}

    class FakeConsumer:
        def __init__(self, **kwargs):
            # Installed kafka-python 3.0.x rejects unknown config names.
            if "api_version_auto_timeout_ms" in kwargs:
                raise RuntimeError("Unrecognized configs: "
                                   "{'api_version_auto_timeout_ms'}")
            captured.update(kwargs)

        def partitions_for_topic(self, topic):
            return {0}

        def assign(self, parts):
            captured["assigned"] = list(parts)

        def end_offsets(self, parts):
            return {tp: 7 for tp in parts}

        def committed(self, tp):
            return types.SimpleNamespace(offset=-1)

        def seek(self, tp, offset):
            captured.setdefault("seek", []).append((tp.topic, offset))

        def poll(self, timeout_ms=None, max_records=None):
            lane._stop.set()
            return {}

        def close(self):
            pass

    fake_kafka = types.ModuleType("kafka")
    fake_kafka.KafkaConsumer = FakeConsumer
    fake_kafka.TopicPartition = _TP
    monkeypatch.setitem(sys.modules, "kafka", fake_kafka)

    lane = KafkaLane("localhost:9092", ["fab.telemetry.cmp"],
                     lambda rec: True, name="t1-kafka")
    lane._run_kafka_python()  # must not raise config error
    assert captured["bootstrap_servers"] == "localhost:9092"
    assert lane.ready.is_set()


def test_mqtt_client_manual_ack_and_inflight_window(monkeypatch):
    calls = {}

    class FakeClient:
        def __init__(self, *args, **kwargs):
            calls["kwargs"] = kwargs

        def max_inflight_messages_set(self, value):
            calls["inflight"] = value

    fake_client_mod = types.ModuleType("paho.mqtt.client")
    fake_client_mod.Client = FakeClient
    fake_client_mod.CallbackAPIVersion = types.SimpleNamespace(VERSION2=2)
    fake_client_mod.MQTTv5 = 5
    fake_client_mod.MQTTv311 = 4
    fake_mqtt = types.ModuleType("paho.mqtt")
    fake_mqtt.client = fake_client_mod
    fake_paho = types.ModuleType("paho")
    fake_paho.mqtt = fake_mqtt
    monkeypatch.setitem(sys.modules, "paho", fake_paho)
    monkeypatch.setitem(sys.modules, "paho.mqtt", fake_mqtt)
    monkeypatch.setitem(sys.modules, "paho.mqtt.client", fake_client_mod)

    lane = MqttLane("localhost", 1883, "fab/#", lambda rec: True)
    _client, _is_v5, manual = lane._make_client()
    assert manual is True
    assert calls["kwargs"].get("manual_ack") is True
    assert calls.get("inflight") == 1000
