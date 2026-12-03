# 07 — Final validation (arena synthesis)

Method: two independent reviewers ran in parallel against the same grounding (repo at `78069e0` + docs 02/04/05/06; 01 and 03 absent on disk, both reviewers recorded that). Runner model line absent, so both seats ran on the parent model; family check did not run. No dropouts. Cross-judge scored candidate 1 higher on all five rubric criteria (evidence 4v3, fidelity 5v2, coverage 4v1, protection 5v1, actionability 5v2). Base is candidate 1. Two grafts ported from candidate 2 after first-hand reruns: per-protocol 10-field matrices and the 363-scale table. Candidate 2's custom-script-only method, jitter-to-pass dedup framing, and `tools/soak.py` unblock note rejected.

Two minimal fixes applied during synthesis with re-verification (candidate 1 observations): gateway-arm failure now closes the entered transport context before raising; `gateway_config_path` validated in `Settings.load()` only when mode is gateway.

## 1. Final architecture

Single input-plane branch in `RelayComposition.startup()`. Transport built above the branch and shared. Generate arm runs facade, pump, delivery unchanged. Gateway arm runs `GatewayIngressService` plus Kafka and MQTT adapters, REST served in-process on 8001. Output always flows through `_ingest_point` into `TransportService`, `StreamStore`, sender flush, `POST /api/ingest`.

## 2. Final directory structure

```
app/services/gateway_ingest/
  __init__.py  types.py  normalize.py  dialects.py
  ingress_service.py  config.py  router.py
  adapters/__init__.py  adapters/kafka.py  adapters/mqtt.py  adapters/rest.py
configs/sender-config.yaml   (byte-identical copy, SHA256 D75FFB7C...1E1CC)
```

## 3. New modules and responsibilities

`types` carries the contracts and error taxonomy. `normalize` holds pure coercion helpers. `dialects` owns the `opcua_json` strategy behind a registry. `ingress_service` solely owns queue, pump, dedup-before-seq, per-stream seq, and publish. Each adapter frames one protocol into `RawGatewayMessage`. `router` maps HTTP status only. `config` derives routes and bounds. Composition owns lifecycle. No module holds two jobs.

## 4. Existing code changes

Tracked edits are three files: `app/core/config.py` (+4 lines: `data_source` Literal, `gateway_config_path`, conditional gateway-file check), `app/composition.py` (mode branch, two lazy client builders, gateway lifecycle, snapshot key, two synthesis fixes), `main.py` (+13 lines: delegating submit, mount). `data_generation/`, `transport/`, `telemetry/`, isaacsim show empty `git diff` and `git status`. Test transition: one regression test now asserts the gateway package exists post-implementation.

## 5. How to run each DATA_SOURCE

```powershell
$env:DATA_SOURCE="generate"; uvicorn main:app --host 0.0.0.0 --port 8001
$env:DATA_SOURCE="gateway"; uvicorn main:app --host 0.0.0.0 --port 8001
```

Bad values fail at `Settings.load()`. A missing gateway config file fails only in gateway mode. Gateway boot without client libraries fails fast naming the extra.

## 6. Kafka, MQTT, REST receive results

Kafka: 15 topics derived, 45-entry explicit assign list, `start_offset latest`, zero `subscribe()` calls in adapter source, construction fails fast without the extra. MQTT: all 8 representative 5-segment topics parse, malformed topics rejected, redelivery collapses 2 to 1. REST: 202, path-400, JSON-400, 429 with `Retry-After: 1`, 413 matrix green; null value and hint mismatch stay 202 at the edge and skip in the pump.

## 7. Normalization results

Per-protocol single message, 10 fields each, all match with real-validator PASS (first-hand rerun): kafka `CMP_001|platen_speed_rpm|1000000|0`, mqtt `DIE_ATTACH_001|bond_force_n|1000000|0`, rest `FACILITY_031|supply_air_temperature_c|1000000|0`. Sender `MessageId` ignored on all three.

## 8. Sequence and dedup results

Restart boots mint disjoint id spaces with seq reset. Identical redelivery publishes once with `dedup=1`. Per-stream counters independent. All first-hand reruns.

## 9. Generate regression results

Facade, pump, transport present with `gateway_ingress=None`; clean shutdown manifest; new gateway tests plus config suite `63 passed`.

## 10. Single, 363, 8880 results

Single 3/3 PASS above. Offline 363/363 normalized, dup 0, rejected 0, ids unique, validator 363/0 (first-hand rerun). 8880 offline reported by candidate 2 (8880/8880, validator clean); treated as supporting, not load proof.

## 11. 10s and 60s results

BLOCKED. No brokers or client libraries installed, no sender endpoints configured, no soak harness exists. Claiming them would violate the evidence rule. Unblock with broker hosts, `pip install kafka-python paho-mqtt`, endpoint values, then timed publish against `telemetry_stats()["gateway"]` and a live Isaac Sim.

## 12. PASS, FAIL, BLOCKED

PASS: all structure, contract, mode, matrix, scale-offline, regression items above. FAIL: none in scope; one pre-existing out-of-scope `test_cli_smoke` README codec failure reproduces on the base commit. BLOCKED: live broker delivery, real partition-count read, 10s soak, 60s soak, soak observability wiring.

## 13. Remaining problems and constraints

Transport-context handling on gateway-arm failure fixed during synthesis. Gateway config late-validation fixed during synthesis. Open: client library selection, broker provisioning, 45-partition field check, REST skip-counter surfacing, Isaac exact-second watermark behavior, queue fraction and dedup cap load numbers.

## 14. What production needs first

Client libraries and broker addresses with credentials. A broker read confirming the 45-partition default. A live Isaac Sim behind `PRODUCT_INGEST_URL`. Timed soaks before any throughput claim.

| 검증 항목 | 결과 | 비고 |
|---|---|---|
| Generate 모드 | PASS | facade, pump, transport, ingress None, clean shutdown |
| Gateway 모드 | PASS | branch builds; boot fails fast naming missing kafka extra |
| Kafka | PASS | 15 topics, 45 assign, latest, no subscribe, fail-fast |
| MQTT | PASS | 8/8 topics, malformed rejected, 2→1 redelivery |
| REST | PASS | 202/400/429/413; null/mismatch stay-202 then pump-skip |
| 공통 정규화 | PASS | 3 protocols × 10 fields, validator PASS |
| Sequence | PASS | relay-minted, per-stream, restart disjoint |
| 중복 제거 | PASS | dedup-before-seq, redelivery 1 publish |
| Isaac Sim 전달 | BLOCKED | no live Sim; offline validator clean 363/363 |
| Generate 회귀 테스트 | PASS | 63 passed incl. settings 5/5 |
| 363건 | PASS | sent=normalized=363, validator 363/0, ids unique |
| 8,880건 | PASS (offline) | candidate 2 run; not load proof |
| 10초 부하 | BLOCKED | no brokers/harness; env+command recorded |
| 60초 부하 | BLOCKED | no brokers/harness; env+command recorded |
